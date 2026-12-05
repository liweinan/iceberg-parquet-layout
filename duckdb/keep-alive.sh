#!/bin/bash
# PID 1 for the DuckDB service. The container stays up so compare.py and the
# duckdb shell can be exec'd after Spark has published /out/spark_status.json.
if [[ $# -eq 0 ]]; then
  echo "[duckdb] container is up and will stay up"
  echo "[duckdb]   docker compose exec duckdb python3 /opt/duckdb/compare.py"
  echo "[duckdb]   docker compose exec -it duckdb duckdb -init /opt/duckdb/cli_init.sql"
  echo "[duckdb]   docker compose exec -it duckdb bash"
  exec sleep infinity
fi
exec "$@"
