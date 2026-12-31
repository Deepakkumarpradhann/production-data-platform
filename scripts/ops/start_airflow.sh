#!/usr/bin/env bash

source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

echo "Starting Airflow infrastructure..."

echo "[1] Starting PostgreSQL"
sudo service postgresql start

"$AIRFLOW_BIN" db check

start_service() {
    local name="$1"
    local pattern="$2"
    shift 2

    if pgrep -u "$(id -u)" -f "$pattern" >/dev/null; then
        echo "$name is already running."
        return 0
    fi

    nohup "$AIRFLOW_BIN" "$@" \
        > "$LOG_DIR/$name.log" 2>&1 &

    local pid=$!
    echo "$pid" > "$PID_DIR/$name.pid"

    sleep 3

    if ! kill -0 "$pid" 2>/dev/null; then
        echo "ERROR: $name failed to start."
        tail -n 20 "$LOG_DIR/$name.log"
        return 1
    fi

    echo "$name started. PID: $pid"
}

echo "[2] Starting API server"

if curl -fsS --max-time 5 "$HEALTH_URL" >/dev/null 2>&1; then
    echo "API server is already responding."
else
    start_service api-server \
        'airflow (api-server|api_ser)' \
        api-server --port "$API_PORT"
fi

echo "Waiting for API readiness..."

for attempt in {1..30}; do
    if curl -fsS --max-time 3 "$HEALTH_URL" >/dev/null 2>&1; then
        break
    fi

    if [[ "$attempt" -eq 30 ]]; then
        echo "ERROR: API server readiness timeout."
        exit 1
    fi

    sleep 2
done

echo "[3] Starting DAG processor"
start_service dag-processor \
    'airflow dag-processor' dag-processor

echo "[4] Starting Triggerer"
start_service triggerer \
    'airflow triggerer' triggerer

echo "[5] Starting Scheduler"
start_service scheduler \
    'airflow scheduler' scheduler

echo "[6] Validating infrastructure"

for attempt in {1..12}; do
    if bash "$PROJECT_ROOT/scripts/ops/status_airflow.sh"; then
        echo "Airflow startup: SUCCESS"
        exit 0
    fi

    sleep 5
done

echo "ERROR: Infrastructure health validation failed."
exit 1
