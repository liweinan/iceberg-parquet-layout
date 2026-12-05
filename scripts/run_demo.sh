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

echo "==> MinIO"
docker compose up -d minio
docker compose run --rm create-bucket

echo "==> Spark: one unskippable Parquet file"
docker compose run --rm spark /opt/jobs/write_monolith.py

echo "==> Spark: rewrite into ~64MB files ordered by event_date"
docker compose run --rm spark /opt/jobs/rewrite_split.py

echo "==> DuckDB: same filter on both layouts"
docker compose run --rm duckdb

echo
echo "MinIO console: http://localhost:9101  (admin / password)"
echo "Bucket path:   warehouse/iceberg/lab/"
echo "Layout report: ${ROOT}/out/layout_report.json"
echo "Comparison:    ${ROOT}/out/compare_result.json"
echo "Learning report: ${ROOT}/out/REPORT.md"
echo "Stop and delete the warehouse volume: docker compose down -v"
