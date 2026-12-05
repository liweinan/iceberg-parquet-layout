#!/usr/bin/env bash
# Re-run the DuckDB comparison inside the duckdb container and write the
# learning report. Spark must already have written both Iceberg tables, and
# out/layout_report.json must describe them.
#
#   ./scripts/compare_report.sh
#
# compare.py measures both layouts, writes out/compare_result.json, and writes
# out/REPORT.md. It waits while /out/spark_status.json says Spark is writing.
# To rebuild the markdown from JSON that is already on disk, without scanning:
#
#   docker compose exec -T duckdb python3 /opt/duckdb/write_report.py

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT}"

if [[ ! -f out/layout_report.json ]]; then
  echo "out/layout_report.json is missing. Run ./scripts/run_demo.sh first." >&2
  exit 1
fi

docker compose up -d duckdb
docker compose exec -T duckdb python3 /opt/duckdb/compare.py

echo "Learning report: ${ROOT}/out/REPORT.md"
