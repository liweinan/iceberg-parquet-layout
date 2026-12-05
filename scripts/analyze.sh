#!/usr/bin/env bash
# Print the Spark SQL tour and the DuckDB CLI tour against the tables the
# demo already wrote. Run ./scripts/run_demo.sh first.

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT}"

if [[ ! -f out/layout_report.json ]]; then
  echo "out/layout_report.json is missing. Run ./scripts/run_demo.sh first." >&2
  exit 1
fi

echo "==> Spark SQL"
"${ROOT}/scripts/spark_sql.sh" -f /opt/sql/tour.sql

echo "==> DuckDB CLI"
"${ROOT}/scripts/duckdb_cli.sh" -bail -f /opt/duckdb/sql/tour.sql
