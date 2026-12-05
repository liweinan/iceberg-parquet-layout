#!/bin/bash
# PID 1 for the Spark service. With no arguments the container stays up so
# `docker compose exec` can run spark-submit, spark-sql, or a shell later.
# Arguments are executed and their status is returned; the service itself
# is only replaced when this script is PID 1 and you pass a command.
if [[ $# -eq 0 ]]; then
  echo "[spark] container is up and will stay up"
  echo "[spark]   docker compose exec spark bash /opt/jobs/run_pipeline.sh"
  echo "[spark]   docker compose exec spark /opt/spark/bin/spark-submit /opt/jobs/write_monolith.py"
  echo "[spark]   docker compose exec -it spark /opt/spark/bin/spark-sql"
  echo "[spark]   docker compose exec -it spark bash"
  exec sleep infinity
fi
exec "$@"
