#!/usr/bin/env bash
# One-command environment setup. Resource settings are explicit: VM 8 vCPU / 16 GiB / 50 GiB; PG 3 GiB; ES 4 GiB (2 GiB heap).
# Reduce CDC_VM_MEM if other work needs memory; do not go below ~8 GiB (ES + PG + page cache).
set -euo pipefail
cd "$(dirname "$0")/.."
VM_CPU=${CDC_VM_CPU:-8}; VM_MEM=${CDC_VM_MEM:-16}; VM_DISK=${CDC_VM_DISK:-50}
if ! colima list 2>/dev/null | grep -q "^cdcproj .*Running"; then
  colima start cdcproj --cpu "$VM_CPU" --memory "$VM_MEM" --disk "$VM_DISK" --vm-type vz --runtime docker
fi
docker context use colima-cdcproj >/dev/null
colima ssh -p cdcproj -- sudo sysctl -w vm.max_map_count=262144 >/dev/null   # Elasticsearch requirement (resets on VM restart)
docker compose -f experiments/docker-compose.yml up -d
if [ ! -x .venv/bin/python ]; then
  uv venv --python "${CDC_PYTHON:-/opt/homebrew/bin/python3.12}" .venv
  uv pip install --python .venv/bin/python -r requirements.txt
fi
./scripts/health.sh
