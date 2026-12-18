#!/usr/bin/env bash
# Run Airflow for this project:   ./airflow/airflow.sh standalone   (UI on http://localhost:8080)
# Everything Airflow writes (config, SQLite db, logs, login password) stays in ./airflow, git-ignored.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
export AIRFLOW_HOME="$ROOT/airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$ROOT/airflow/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export DB_PROJECT_ROOT="$ROOT"
# standalone starts its parts by calling "airflow" again: it must be on PATH.
export PATH="$ROOT/.venv-airflow/bin:$PATH"
export PYTHONPATH="$ROOT${PYTHONPATH:+:$PYTHONPATH}"
# macOS: forked task processes crash without these.
export OBJC_DISABLE_INITIALIZE_FORK_SAFETY=YES
export no_proxy='*'
exec "$ROOT/.venv-airflow/bin/airflow" "$@"
