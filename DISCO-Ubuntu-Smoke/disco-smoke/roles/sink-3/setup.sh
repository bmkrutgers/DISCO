#!/bin/bash
set -euo pipefail
cd /local/disco
exec > >(tee -a setup.log) 2>&1
ip route replace 10.237.0.1/32 via 10.237.3.1 src 10.237.3.2
