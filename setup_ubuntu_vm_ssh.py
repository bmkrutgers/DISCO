"""Set up key-based SSH from the current Windows account to the Ubuntu VM."""
from pathlib import Path
import re
import shlex
import subprocess


def main():
    target = "bmk@192.168.29.249"
    directory = Path.home() / ".ssh"
    directory.mkdir(mode=0o700, exist_ok=True)
    key = directory / "id_ed25519"
    public = directory / "id_ed25519.pub"
    if not key.exists():
        if public.exists():
            raise SystemExit(f"Public key already exists without its private key: {public}")
        subprocess.run(["ssh-keygen", "-t", "ed25519", "-f", str(key),
                        "-C", "Windows login to Ubuntu VM", "-N", ""], check=True)
    # Derive the public part from the actual private key, including on retries.
    fields = subprocess.check_output(["ssh-keygen", "-y", "-f", str(key)], text=True).split()
    if len(fields) < 2 or fields[0] != "ssh-ed25519" or not re.fullmatch(r"[A-Za-z0-9+/]+=*", fields[1]):
        raise SystemExit(f"Unexpected key format at {key}")
    entry = shlex.quote(" ".join(fields[:2]))
    install = (
        'set -eu; umask 077; cd "$HOME"; mkdir -p .ssh; chmod 700 .ssh; '
        'touch .ssh/authorized_keys; chmod 600 .ssh/authorized_keys; '
        f"if ! awk -v wanted={shlex.quote(fields[1])} "
        """'($1=="ssh-ed25519" && $2==wanted){found=1} END{exit !found}' .ssh/authorized_keys; """
        f"""then printf '\\n%s\\n' {entry} >> .ssh/authorized_keys; fi"""
    )
    ssh = ["ssh", "-o", "ConnectTimeout=8", "-o", "IdentitiesOnly=yes", "-i", str(key)]
    subprocess.run([*ssh, target, install], check=True)
    user = subprocess.check_output([*ssh, "-o", "PreferredAuthentications=publickey",
                                    "-o", "PasswordAuthentication=no", target, "id -un"], text=True).strip()
    if user != "bmk":
        raise SystemExit(f"Unexpected login identity: {user}")
    print(f"Verified public-key login. Connect with: ssh {target}")


if __name__ == "__main__":
    main()
