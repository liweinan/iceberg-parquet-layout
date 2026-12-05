# Iceberg Parquet Layout Lab

A self-contained lab for one question: why does the same DuckDB filter read a huge amount of a single Parquet file, and only a slice of the table after Spark rewrites it into ~64MB files?

```text
Spark local  --->  Iceberg table on MinIO (s3://warehouse/iceberg)
                         |
                         |  metadata.json + Parquet data files
                         v
                    DuckDB iceberg_scan
```

Two tables, one schema, one query:

| Table | What Spark writes | What DuckDB can skip |
| --- | --- | --- |
| `demo.lab.events_monolith` | 1 or 2 files, one row group, dates unsorted | Nothing. The row-group min/max covers every day. |
| `demo.lab.events_split` | ~64MB files, range-partitioned and sorted by `event_date` | Every file whose min/max does not contain the filter day. |

Splitting a file is not enough. An unsorted 64MB file still contains every day, so its statistics still match the filter. The rewrite sorts.

The longer explanation is in [docs/LAYOUT_AND_PUSHDOWN.md](docs/LAYOUT_AND_PUSHDOWN.md).

## What is in the stack

- **MinIO** is the object store. The API inside the compose network is `minio:9000`. On the host it is published as `localhost:9100` (console `localhost:9101`) so it does not collide with another lab already bound to 9000.
- **Spark 3.5.5** runs in local mode. It writes Iceberg through `S3FileIO`. There is no cluster and no Postgres.
- **Iceberg Hadoop catalog** stores `metadata.json` next to the data files under `s3://warehouse/iceberg`. DuckDB opens that metadata file. A JDBC catalog is not required for this lesson. Creating the namespace directory still goes through Hadoop's S3A filesystem; the Parquet files themselves are written by Iceberg's S3FileIO. Both jars are in the Spark image for that split.
- **DuckDB 1.5.5** loads `iceberg` and `httpfs` and runs `iceberg_scan` against each table.

Credentials are the MinIO demo pair `admin` / `password`. Do not point this compose file at a real bucket.

## Run

Docker needs enough memory for a 6GB Spark heap. Give the Docker VM at least 10GB before a default 1GiB dataset. The first run downloads Spark, Iceberg jars, DuckDB, and the DuckDB extensions.

Host proxy defaults match the other labs in this tree: `127.0.0.1:7890` for pulls, `host.docker.internal:7890` for image builds. Set `BUILD_HTTP_PROXY` and `BUILD_HTTPS_PROXY` empty when the machine can reach Maven Central and PyPI directly. Copy [.env.example](.env.example) to `.env` to override.

```bash
chmod +x scripts/run_demo.sh
./scripts/run_demo.sh
```

A smaller first pass:

```bash
DATA_SIZE_MB=256 ./scripts/run_demo.sh
```

`DATA_SIZE_MB` below 256 is rejected by the rewrite. There is not enough data to roll more than one ~64MB file.

Stages, if you want to rerun one of them:

```bash
docker compose run --rm spark /opt/jobs/write_monolith.py
docker compose run --rm spark /opt/jobs/rewrite_split.py
docker compose run --rm duckdb
```

Spark UI is on http://localhost:4040 while a Spark container is alive. It exits with the job.

When the script finishes, DuckDB prints a side-by-side count of files, bytes read, and buffer-pool memory. The check that must pass is: the split scan reads less than half as many bytes as the monolith scan, and the aggregates match.

A `DATA_SIZE_MB=256` run produced one 274MB monolith file whose row group spans 2024-01-01 through 2024-06-28, and five split files of 52–58MB. The filter day sat in one of those five. DuckDB read 271MB from the monolith and 54MB from the split layout, opened 1 file either way, and the eight `category` aggregates matched.

Details land in:

- `out/layout_report.json` — file paths, sizes, and `event_date` min/max from Iceberg
- `out/compare_result.json` — DuckDB metrics
- `out/explain_monolith.txt` and `out/explain_split.txt` — `EXPLAIN ANALYZE`

MinIO console: http://localhost:9101 (`admin` / `password`). Browse `warehouse/iceberg/lab/`.

Stop the lab and delete the warehouse:

```bash
docker compose down -v
```

Changing `FILTER_DAY_OFFSET` only takes effect if `write_monolith.py` runs again. The rewrite and DuckDB read `filter_date` from `out/layout_report.json`.

## The query

Both layouts run this shape of SQL. `version` is the metadata file stem (`v1` from `v1.metadata.json`).

```sql
SELECT category,
       count(*) AS row_count,
       sum(amount) AS amount_sum,
       sum(octet_length(payload)) AS payload_bytes
FROM iceberg_scan('s3://warehouse/iceberg/lab/events_monolith',
                  version = 'v1',
                  allow_moved_paths = true)
WHERE event_date = DATE '2024-06-15'
GROUP BY category
ORDER BY category
```

`sum(octet_length(payload))` is there so the scan has to decompress the fat column. Dropping `payload` from the SELECT list lets projection pushdown skip it, and the byte counts collapse to the small columns. `count(*) * 512` would not read the column either.

`event_date` is `2024-01-01` plus `event_id % 180`. Offset 166 is `2024-06-15`.

## Project layout

```text
docker-compose.yml          MinIO, bucket bootstrap, Spark, DuckDB
spark/Dockerfile            Spark 3.5.5 + Iceberg 1.11.0 runtime and AWS bundle
spark/conf/spark-defaults.conf
spark/jobs/common.py        schema, bounds decoding, layout assertions
spark/jobs/write_monolith.py
spark/jobs/rewrite_split.py
duckdb/Dockerfile           DuckDB 1.5.5 with iceberg and httpfs cached
duckdb/compare.py
scripts/run_demo.sh
docs/LAYOUT_AND_PUSHDOWN.md
```

`python3 spark/jobs/common.py` runs the date-decoder self-check on the host. It does not need PySpark or Docker.

## Knobs

| Variable | Default | Effect |
| --- | --- | --- |
| `DATA_SIZE_MB` | `1024` | Payload MiB aimed at the monolith. Other columns add a little on top. |
| `FILTER_DAY_OFFSET` | `166` | Day the query keeps. `0` is 2024-01-01. Must be `0..179`. |
| `GENERATION_PARTITIONS` | `8` | Parallelism while hashing the payload. The write still uses one task. |
| `SPARK_LOG_LEVEL` | `WARN` | Set `INFO` when you want the S3 client logs. |

Spark heap is `spark.driver.memory=6g` in [spark/conf/spark-defaults.conf](spark/conf/spark-defaults.conf). That file is read by `spark-submit` before the JVM starts. Changing it from Python does nothing. The compose service caps the container at 10GB.
