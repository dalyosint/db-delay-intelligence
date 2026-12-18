#!/usr/bin/env bash
# Run dbt against Databricks from the laptop:
#   ./dbt/dbt.sh build        ./dbt/dbt.sh run -s silver_stops
# Loads .env and, if DATABRICKS_TOKEN is not set, borrows a short-lived token from the CLI login.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
set -a; [ -f "$ROOT/.env" ] && . "$ROOT/.env"; set +a
if [ -z "${DATABRICKS_TOKEN:-}" ]; then
  DATABRICKS_TOKEN="$(databricks auth token --profile "${DATABRICKS_CONFIG_PROFILE:-DEFAULT}" \
    | python3 -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')"
  export DATABRICKS_TOKEN
fi
DBT="$ROOT/.venv/bin/dbt"; [ -x "$DBT" ] || DBT=dbt
exec "$DBT" "$@" --project-dir "$ROOT/dbt" --profiles-dir "$ROOT/dbt"
