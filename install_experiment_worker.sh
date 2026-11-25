#!/bin/bash
# Run once as the Ubuntu account that already runs the Emulab experiments.
set -eu
if [ "$(id -u)" = 0 ]; then
    echo 'Run this as your normal Emulab controller user. It invokes sudo only for service installation.' >&2
    exit 1
fi
project=$(cd -- "$(dirname -- "$0")" && pwd -P)
account=$(id -un)
unit=$(mktemp)
trap 'rm -f -- "$unit"' EXIT
# The service reads optional SSH settings from the guest user's own home.
cat > "$unit" <<EOF
[Unit]
Description=DISCO experiment controller
After=network-online.target vboxadd-service.service
Wants=network-online.target
RequiresMountsFor="$project"
StartLimitIntervalSec=0

[Service]
Type=simple
User=$account
WorkingDirectory=$project
Environment=PYTHONUNBUFFERED=1
EnvironmentFile=-$HOME/.config/disco/controller.env
ExecStart=/usr/bin/python3 "$project/experiment_control.py" worker
Restart=on-failure
RestartSec=8
KillMode=mixed
TimeoutStopSec=180

[Install]
WantedBy=multi-user.target
EOF
mkdir -p "$HOME/.config/disco"
if [ ! -e "$HOME/.config/disco/controller.env" ]; then
    python3 - "$HOME/.config/disco/controller.env" <<'PY'
import os, pathlib, sys
key = os.environ.get('PICO_SSH_KEY') or os.environ.get('DISCO_SSH_KEY')
with pathlib.Path(sys.argv[1]).open('x') as f:
    if key:
        path = str(pathlib.Path(key).expanduser().resolve())
        f.write('PICO_SSH_KEY="' + path.replace('\\','\\\\').replace('"','\\"') + '"\n')
PY
fi
sudo install -m 0644 "$unit" /etc/systemd/system/disco-experiments.service
sudo systemctl daemon-reload
sudo systemctl enable --now disco-experiments.service
systemctl is-active disco-experiments.service
python3 "$project/experiment_control.py" status
