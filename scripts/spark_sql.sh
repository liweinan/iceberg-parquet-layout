#!/usr/bin/env bash
# Open Spark SQL against the Iceberg catalog, or run the statements you pass.
#
#   ./scripts/spark_sql.sh
#   ./scripts/spark_sql.sh -e "SHOW TABLES IN demo.lab"
#   ./scripts/spark_sql.sh -f /opt/sql/tour.sql
#
# The image entrypoint is spark-submit. This script switches it to spark-sql
# and mounts spark/sql at /opt/sql. spark-defaults.conf already points the
# `demo` catalog at s3://warehouse/iceberg. MinIO must be up; compose starts it.

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT}"

run_args=(--rm)
if [[ $# -eq 0 && -t 0 && -t 1 ]]; then
  run_args+=(-it)
fi

exec docker compose run "${run_args[@]}" \
  -v "${ROOT}/spark/sql:/opt/sql:ro" \
  --entrypoint /opt/spark/bin/spark-sql \
  spark \
  --name iceberg-sql \
  --conf spark.ui.showConsoleProgress=false \
  "$@"
