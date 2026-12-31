#!/usr/bin/env bash

set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

cd "$PROJECT_ROOT"

source .venv-airflow/bin/activate

export AIRFLOW_HOME="$HOME/airflow-production-platform"
export AIRFLOW__CORE__DAGS_FOLDER="$PROJECT_ROOT/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__DEFAULT_TIMEZONE=Asia/Kolkata

export AIRFLOW__API__PORT=8081
export AIRFLOW__API__BASE_URL="http://localhost:8081"
export AIRFLOW__CORE__EXECUTION_API_SERVER_URL="http://localhost:8081/execution/"

echo "Starting Olist Production Data Platform"
echo "Airflow UI: http://localhost:8081"
echo "Timezone: Asia/Kolkata"

exec airflow standalone
