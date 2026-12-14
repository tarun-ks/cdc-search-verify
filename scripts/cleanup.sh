#!/usr/bin/env bash
# Stop and remove the experiment containers (data is disposable: every run rebuilds source and index).
# Usage: scripts/cleanup.sh        containers only
#        scripts/cleanup.sh --vm   also stop the Colima VM (does not delete it)
cd "$(dirname "$0")/.."
docker compose -f experiments/docker-compose.yml down -v
[ "${1:-}" = "--vm" ] && colima stop cdcproj
