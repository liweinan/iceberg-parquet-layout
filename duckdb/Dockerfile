# DuckDB plus the iceberg and httpfs extensions, baked in at build time.
# The running container clears HTTP_PROXY so queries to MinIO stay on the
# compose network. Re-running INSTALL in compare.py then hits this cache.
#
#   docker compose build --build-arg HTTP_PROXY=http://host.docker.internal:7890

ARG HTTP_PROXY
ARG HTTPS_PROXY
ARG NO_PROXY=localhost,127.0.0.1

FROM python:3.12-slim-bookworm

ARG HTTP_PROXY
ARG HTTPS_PROXY
ARG NO_PROXY

ENV http_proxy=${HTTP_PROXY} \
    https_proxy=${HTTPS_PROXY} \
    HTTP_PROXY=${HTTP_PROXY} \
    HTTPS_PROXY=${HTTPS_PROXY} \
    NO_PROXY=${NO_PROXY} \
    no_proxy=${NO_PROXY} \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

# 1.5.5 matches the DuckDB line already used by learns/play-duckdb.
# compare.py calls iceberg_scan(path, version = '...', allow_moved_paths = true),
# which is the 1.5 function shape. DuckDB 2.x is intentionally not used here.
RUN pip install --no-cache-dir "duckdb==1.5.5" \
    && python -c "import duckdb; c=duckdb.connect('/tmp/ext.duckdb'); c.execute('INSTALL httpfs'); c.execute('INSTALL iceberg'); c.close()" \
    && rm -f /tmp/ext.duckdb

WORKDIR /opt/duckdb
COPY compare.py /opt/duckdb/compare.py

ENTRYPOINT ["python3", "/opt/duckdb/compare.py"]
