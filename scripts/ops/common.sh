#!/usr/bin/env bash

set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

AIRFLOW_ENV_FILE="$HOME/.config/airflow/airflow.env"

if [[ ! -f "$AIRFLOW_ENV_FILE" ]]; then
    echo "ERROR: Airflow configuration file not found."
    exit 1
fi

source "$AIRFLOW_ENV_FILE"

AIRFLOW_BIN="$PROJECT_ROOT/.venv-airflow/bin/airflow"

if [[ ! -x "$AIRFLOW_BIN" ]]; then
    echo "ERROR: Airflow executable not found."
    exit 1
fi

LOG_DIR="$AIRFLOW_HOME/logs"
PID_DIR="$AIRFLOW_HOME/pids"

mkdir -p "$LOG_DIR" "$PID_DIR"

API_PORT="${AIRFLOW__API__PORT:-8081}"
HEALTH_URL="http://localhost:${API_PORT}/api/v2/monitor/health"

cd "$PROJECT_ROOT"
