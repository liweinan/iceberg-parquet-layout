#!/usr/bin/env bash
# Open Spark SQL against the Iceberg catalog, or run the statements you pass.
#
#   ./scripts/spark_sql.sh
#   ./scripts/spark_sql.sh -e "SHOW TABLES IN demo.lab"
#   ./scripts/spark_sql.sh -f /opt/sql/tour.sql
#
# The Spark service stays up. This exec's spark-sql into it. spark-defaults.conf
# already points the `demo` catalog at s3://warehouse/iceberg. SQL files are
# mounted at /opt/sql.

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT}"

docker compose up -d spark

exec_args=(-T)
if [[ $# -eq 0 && -t 0 && -t 1 ]]; then
  exec_args=(-it)
fi

exec docker compose exec "${exec_args[@]}" \
  spark \
  /opt/spark/bin/spark-sql \
  --name iceberg-sql \
  --conf spark.ui.showConsoleProgress=false \
  "$@"
