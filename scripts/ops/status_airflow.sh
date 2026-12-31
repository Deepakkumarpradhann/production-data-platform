#!/usr/bin/env bash

source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

echo "======================================"
echo " AIRFLOW INFRASTRUCTURE HEALTH CHECK"
echo "======================================"

echo
echo "[1] Metadata database connectivity"

"$AIRFLOW_BIN" db check

echo
echo "[2] Airflow service health"

curl -fsS --max-time 10 "$HEALTH_URL" \
    | "$PROJECT_ROOT/.venv-airflow/bin/python" -c '
import json
import sys

health = json.load(sys.stdin)

services = [
    "metadatabase",
    "scheduler",
    "triggerer",
    "dag_processor",
]

all_healthy = True

for service in services:
    status = health.get(service, {}).get("status", "unknown")
    print(f"{service:20} : {status.upper()}")

    if status != "healthy":
        all_healthy = False

print("-" * 40)

if all_healthy:
    print("Overall status: HEALTHY")
else:
    print("Overall status: UNHEALTHY")

sys.exit(0 if all_healthy else 1)
'
