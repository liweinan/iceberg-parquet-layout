#!/usr/bin/env bash
# Open the DuckDB shell, or run the statements you pass.
#
#   ./scripts/duckdb_cli.sh
#   ./scripts/duckdb_cli.sh -c "SELECT version();"
#   ./scripts/duckdb_cli.sh -f /opt/duckdb/sql/tour.sql
#
# The DuckDB service stays up. cli_init.sql loads httpfs and iceberg and
# creates the MinIO secret before your statements. The pip package has no
# shell; the image installs the official `duckdb` binary.

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT}"

docker compose up -d duckdb

exec_args=(-T)
if [[ $# -eq 0 && -t 0 && -t 1 ]]; then
  exec_args=(-it)
fi

exec docker compose exec "${exec_args[@]}" \
  duckdb \
  duckdb \
  -init /opt/duckdb/cli_init.sql \
  "$@"
