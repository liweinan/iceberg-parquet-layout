#!/usr/bin/env bash
# Build the images, write the monolithic Iceberg table, rewrite it into ~64MB
# files, then run the DuckDB comparison.
#
# Docker Desktop pulls images on the host, so HTTP_PROXY points at 127.0.0.1.
# Image builds reach the host proxy through host.docker.internal.
# Containers that talk to MinIO clear their proxy; see docker-compose.yml.
#
#   DATA_SIZE_MB=256 ./scripts/run_demo.sh
#   FILTER_DAY_OFFSET=10 ./scripts/run_demo.sh

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT}"

if [[ -f .env ]]; then
  set -a
  # shellcheck disable=SC1091
  source .env
  set +a
fi

if [[ "${CI:-}" == "true" ]]; then
  export http_proxy=""
  export https_proxy=""
  export HTTP_PROXY=""
  export HTTPS_PROXY=""
  export BUILD_HTTP_PROXY=""
  export BUILD_HTTPS_PROXY=""
  export NO_PROXY="${NO_PROXY:-*}"
else
  export http_proxy="${http_proxy:-http://127.0.0.1:7890}"
  export https_proxy="${https_proxy:-http://127.0.0.1:7890}"
  export HTTP_PROXY="${HTTP_PROXY:-http://127.0.0.1:7890}"
  export HTTPS_PROXY="${HTTPS_PROXY:-http://127.0.0.1:7890}"
  export BUILD_HTTP_PROXY="${BUILD_HTTP_PROXY:-http://host.docker.internal:7890}"
  export BUILD_HTTPS_PROXY="${BUILD_HTTPS_PROXY:-http://host.docker.internal:7890}"
  export NO_PROXY="${NO_PROXY:-localhost,127.0.0.1,host.docker.internal,minio}"
fi

export DATA_SIZE_MB="${DATA_SIZE_MB:-1024}"
export FILTER_DAY_OFFSET="${FILTER_DAY_OFFSET:-166}"

mkdir -p "${ROOT}/out"

echo "HTTP_PROXY=${HTTP_PROXY} (docker pull)"
echo "BUILD_HTTP_PROXY=${BUILD_HTTP_PROXY} (image build)"
echo "DATA_SIZE_MB=${DATA_SIZE_MB}"
echo "FILTER_DAY_OFFSET=${FILTER_DAY_OFFSET}"

docker compose build

echo "==> MinIO, Spark, and DuckDB stay up"
docker compose up -d
docker compose run --rm create-bucket

echo "==> Spark pipeline inside the running container"
rm -f out/spark_status.json
docker compose exec -T \
  -e "DATA_SIZE_MB=${DATA_SIZE_MB}" \
  -e "FILTER_DAY_OFFSET=${FILTER_DAY_OFFSET}" \
  spark bash /opt/jobs/run_pipeline.sh &
spark_exec_pid=$!

echo "==> wait until Spark publishes a running status, then start DuckDB"
spark_phase=""
for _ in $(seq 1 60); do
  if [[ -f out/spark_status.json ]]; then
    spark_phase="$(python3 -c 'import json; print(json.load(open("out/spark_status.json"))["phase"])' 2>/dev/null || true)"
    if [[ "${spark_phase}" == "monolith" || "${spark_phase}" == "monolith_done" || "${spark_phase}" == "split" || "${spark_phase}" == "failed" ]]; then
      echo "==> Spark phase=${spark_phase}; DuckDB will wait until phase=ready"
      break
    fi
  fi
  sleep 1
done
if [[ -z "${spark_phase}" ]]; then
  echo "Spark did not publish /out/spark_status.json" >&2
  exit 1
fi

docker compose exec -T duckdb python3 /opt/duckdb/compare.py &
duck_exec_pid=$!

spark_rc=0
duck_rc=0
wait "${spark_exec_pid}" || spark_rc=$?
wait "${duck_exec_pid}" || duck_rc=$?
if [[ "${spark_rc}" -ne 0 || "${duck_rc}" -ne 0 ]]; then
  echo "Spark pipeline exited ${spark_rc}; DuckDB compare exited ${duck_rc}" >&2
  exit 1
fi

echo
echo "MinIO console: http://localhost:9101  (admin / password)"
echo "Bucket path:   warehouse/iceberg/lab/"
echo "Layout report: ${ROOT}/out/layout_report.json"
echo "Spark status:  ${ROOT}/out/spark_status.json"
echo "Comparison:    ${ROOT}/out/compare_result.json"
echo "Learning report: ${ROOT}/out/REPORT.md"
echo "Spark and DuckDB are still running."
echo "  docker compose exec -it spark bash"
echo "  docker compose exec -it spark /opt/spark/bin/spark-sql"
echo "  docker compose exec -it duckdb duckdb -init /opt/duckdb/cli_init.sql"
echo "Stop and delete the warehouse volume: docker compose down -v"
