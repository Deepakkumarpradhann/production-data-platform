#!/usr/bin/env bash

set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

cd "$PROJECT_ROOT"

echo "===== ENVIRONMENT VALIDATION ====="

test -x .venv/bin/python

.venv/bin/python --version

.venv/bin/python -c "import pyspark; print('PySpark:', pyspark.__version__)"

java -version

for layer in bronze silver gold; do
    test -f "scripts/run_${layer}.py"
    echo "PASS: ${layer} pipeline script"
done

test -s config/dev.yaml
test -s config/sources.yaml
test -s config/gold.yaml
test -s config/gold_quality.yaml

echo "ENVIRONMENT VALIDATION PASSED"
