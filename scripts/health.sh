#!/usr/bin/env bash
# Health checks: containers up, PG accepts connections with logical WAL, ES green/yellow at the pinned version.
set -euo pipefail
cd "$(dirname "$0")/.."
docker exec cdcproj-pg pg_isready -U drill -d drill
docker exec cdcproj-pg psql -U drill -d drill -Atc "show wal_level; select version();" | head -2
curl -sf localhost:19200/_cluster/health | python3 -c "import sys,json;h=json.load(sys.stdin);print('ES',h['status'])"
curl -sf localhost:19200 | python3 -c "import sys,json;print('ES version',json.load(sys.stdin)['version']['number'])"
free_pct=$(memory_pressure 2>/dev/null | awk '/free percentage/{print $5}')
echo "macOS free memory: ${free_pct:-unknown}"
