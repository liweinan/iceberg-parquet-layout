#!/usr/bin/env bash
# Open the DuckDB shell, or run the statements you pass.
#
#   ./scripts/duckdb_cli.sh
#   ./scripts/duckdb_cli.sh -c "SELECT version();"
#   ./scripts/duckdb_cli.sh -f /opt/duckdb/sql/tour.sql
#
# cli_init.sql loads httpfs and iceberg and creates the MinIO secret before
# your statements. The pip package has no shell; the image installs the
# official `duckdb` binary. MinIO must be up; compose starts it.

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT}"

run_args=(--rm)
if [[ $# -eq 0 && -t 0 && -t 1 ]]; then
  run_args+=(-it)
fi

exec docker compose run "${run_args[@]}" \
  -v "${ROOT}/duckdb/cli_init.sql:/opt/duckdb/cli_init.sql:ro" \
  -v "${ROOT}/duckdb/sql:/opt/duckdb/sql:ro" \
  --entrypoint duckdb \
  duckdb \
  -init /opt/duckdb/cli_init.sql \
  "$@"
