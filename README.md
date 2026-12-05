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

The longer explanation is in [docs/LAYOUT_AND_PUSHDOWN.md](docs/LAYOUT_AND_PUSHDOWN.md). The captured 256MB run, including schema, Parquet bounds, manifest versions, and the DuckDB plans, is in [docs/DATA_AND_EXECUTION.md](docs/DATA_AND_EXECUTION.md).

## What is in the stack

- **MinIO** is the object store. The API inside the compose network is `minio:9000`. On the host it is published as `localhost:9100` (console `localhost:9101`) so it does not collide with another lab already bound to 9000.
- **Spark 4.1.4** runs in local mode. It writes Iceberg through `S3FileIO`. There is no cluster and no Postgres. Spark 4.3 is newer, and Iceberg 1.12.0 does not publish a 4.3 runtime. The 4.1 jar does not load on 4.3.
- **Iceberg Hadoop catalog** stores `metadata.json` next to the data files under `s3://warehouse/iceberg`. DuckDB opens that metadata file. A JDBC catalog is not required for this lesson. Creating the namespace directory still goes through Hadoop's S3A filesystem; the Parquet files themselves are written by Iceberg's S3FileIO. Both jars are in the Spark image for that split.
- **DuckDB 2.0.1** loads `iceberg` and `httpfs` and runs `iceberg_scan` against each table.

Credentials are the MinIO demo pair `admin` / `password`. Do not point this compose file at a real bucket.

## Run

Docker needs enough memory for a 6GB Spark heap. Give the Docker VM at least 10GB before a default 1GiB dataset. The first run downloads Spark, Iceberg jars, DuckDB, and the DuckDB extensions.

Host proxy defaults match the other labs in this tree: `127.0.0.1:7890` for pulls, `host.docker.internal:7890` for image builds. Set `BUILD_HTTP_PROXY` and `BUILD_HTTPS_PROXY` empty when the machine can reach Maven Central and PyPI directly. Copy [.env.example](.env.example) to `.env` to override.

`docker compose up -d` starts MinIO, creates the bucket, and leaves the Spark and DuckDB containers running. It does not write the tables. Jobs run inside those containers with `docker compose exec`, and the containers are still there afterward, so a shell, `spark-sql`, or the DuckDB CLI can be opened without starting a new one.

Spark writes `/out/spark_status.json` before it drops a table. `compare.py` waits while that file says `monolith`, `monolith_done`, or `split`, and scans once the phase is `ready`. A compare started during the rewrite does not exit on a missing `v2.metadata.json`.

Run the write to completion, then compare. The status is already `ready`, so compare scans immediately:

```bash
docker compose up -d
docker compose exec spark bash /opt/jobs/run_pipeline.sh
docker compose exec duckdb python3 /opt/duckdb/compare.py
```

`./scripts/run_demo.sh` brings the same containers up, starts the pipeline, and starts `compare.py` while the phase is still `monolith`. Compare prints `waiting` until `ready`. Both containers are still running when the script exits.

A smaller first pass:

```bash
DATA_SIZE_MB=256 ./scripts/run_demo.sh
```

`DATA_SIZE_MB` below 256 is rejected by the rewrite. There is not enough data to roll more than one ~64MB file.

Stages, exec'd into the containers that `up` already started:

```bash
docker compose exec spark /opt/spark/bin/spark-submit /opt/jobs/write_monolith.py
docker compose exec spark /opt/spark/bin/spark-submit /opt/jobs/rewrite_split.py
docker compose exec duckdb python3 /opt/duckdb/compare.py
```

A shell in the same containers:

```bash
docker compose exec -it spark bash
docker compose exec -it spark /opt/spark/bin/spark-sql
docker compose exec -it duckdb bash
docker compose exec -it duckdb duckdb -init /opt/duckdb/cli_init.sql
docker compose exec minio sh
```

Spark UI is on http://localhost:4040 while a `spark-submit` or `spark-sql` process is running. The container stays up after that process exits.

When `compare.py` finishes, it prints a side-by-side count of files, bytes read, and buffer-pool memory, and writes `out/REPORT.md`. The check that must pass is: the split scan reads less than half as many bytes as the monolith scan, and the aggregates match.

Re-run only the comparison, after both tables already exist:

```bash
./scripts/compare_report.sh
```

That execs `compare.py` in the running DuckDB container. It waits if Spark's status file says a write is in progress. To render the markdown again from JSON already in `out/`:

```bash
docker compose exec -T duckdb python3 /opt/duckdb/write_report.py
```

Spark SQL and the DuckDB shell can query the same tables. The tours and the difference between the catalog and `iceberg_scan` are in [docs/ANALYZING_WITH_CLI.md](docs/ANALYZING_WITH_CLI.md).

```bash
./scripts/spark_sql.sh
./scripts/duckdb_cli.sh
./scripts/analyze.sh
```

The committed evidence is [docs/runs/2026-12-05-256mb](docs/runs/2026-12-05-256mb), written up in [docs/DATA_AND_EXECUTION.md](docs/DATA_AND_EXECUTION.md). That capture is DuckDB 1.5.5, Spark 3.5.5, and Iceberg 1.11.0. It has one 273,586,380-byte monolith file whose row group spans 2024-01-01 through 2024-06-28, and five split files of 51.7–57.8MB. DuckDB read 271,487,027 bytes from the monolith and 54,224,734 bytes from the split layout. The split plan names only `00004`, the file dated 2024-05-24 through 2024-06-28. The eight `category` aggregates match. Peak buffer was 599,653,136 bytes against 119,380,680. A current run (DuckDB 2.0.1, Spark 4.1.4, Iceberg 1.12.0) keeps those dates, row counts, and aggregates. Byte counters and the peak buffer are the ones in `out/REPORT.md`, not the 1.5.5 figures.

A fresh run writes under `out/`, which is gitignored:

- `out/spark_status.json` — `monolith`, `monolith_done`, `split`, `ready`, or `failed`
- `out/layout_report.json` — file paths, sizes, and `event_date` min/max from Iceberg
- `out/compare_result.json` — DuckDB metrics
- `out/explain_monolith.txt` and `out/explain_split.txt` — `EXPLAIN ANALYZE`
- `out/REPORT.md` — the same comparison as a page

MinIO console: http://localhost:9101 (`admin` / `password`). Browse `warehouse/iceberg/lab/`.

Stop the lab and delete the warehouse:

```bash
docker compose down -v
```

Changing `FILTER_DAY_OFFSET` only takes effect if `write_monolith.py` runs again. The rewrite and DuckDB read `filter_date` from `out/layout_report.json`.

## The query

Both layouts run this shape of SQL. `version` is the metadata file stem (`v2` from `v2.metadata.json`). On the captured run the monolith current metadata is `v2` and the split current metadata is `v3`. `v1` is the empty `CREATE TABLE`.

```sql
SELECT category,
       count(*) AS row_count,
       sum(amount) AS amount_sum,
       sum(octet_length(payload)) AS payload_bytes
FROM iceberg_scan('s3://warehouse/iceberg/lab/events_monolith',
                  version = 'v2',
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
spark/Dockerfile            Spark 4.1.4 + Iceberg 1.12.0 runtime and S3A jars
spark/conf/spark-defaults.conf
spark/jobs/common.py        schema, bounds decoding, layout assertions, spark_status.json
spark/jobs/keep-alive.sh    entrypoint; with no args it becomes sleep infinity
spark/jobs/run_pipeline.sh  monolith, then split, inside the running Spark container
spark/jobs/write_monolith.py
spark/jobs/rewrite_split.py
duckdb/Dockerfile           DuckDB 2.0.1 with iceberg and httpfs cached
duckdb/keep-alive.sh        entrypoint; with no args it becomes sleep infinity
duckdb/compare.py           waits on spark_status.json, then the same filter on both layouts
duckdb/write_report.py      renders out/REPORT.md from the JSON
duckdb/cli_init.sql         loads httpfs, iceberg, and the MinIO secret
duckdb/sql/tour.sql         DuckDB shell tour of snapshots, manifests, and EXPLAIN ANALYZE
spark/sql/tour.sql          Spark SQL tour of .files, snapshots, and EXPLAIN
scripts/compare_report.sh   execs compare.py when both tables already exist
scripts/spark_sql.sh        spark-sql against the demo catalog
scripts/duckdb_cli.sh       official duckdb shell with the MinIO secret
scripts/analyze.sh          runs both tours
scripts/run_demo.sh
docs/LAYOUT_AND_PUSHDOWN.md
docs/ANALYZING_WITH_CLI.md    how to read the Iceberg metadata from each CLI
docs/DATA_AND_EXECUTION.md    schema, manifests, and the measured DuckDB plans
docs/runs/2026-12-05-256mb/   JSON captured from that run
```

`python3 spark/jobs/common.py` runs the date-decoder self-check on the host. It does not need PySpark or Docker.

## Knobs

| Variable | Default | Effect |
| --- | --- | --- |
| `DATA_SIZE_MB` | `1024` | Payload MiB aimed at the monolith. Other columns add a little on top. |
| `FILTER_DAY_OFFSET` | `166` | Day the query keeps. `0` is 2024-01-01. Must be `0..179`. |
| `GENERATION_PARTITIONS` | `8` | Parallelism while hashing the payload. The write still uses one task. |
| `SPARK_LOG_LEVEL` | `WARN` | Set `INFO` when you want the S3 client logs. |
| `SPARK_WAIT_SECONDS` | `3600` | How long `compare.py` waits while Spark's phase is `monolith`, `monolith_done`, or `split`. |

Spark heap is `spark.driver.memory=6g` in [spark/conf/spark-defaults.conf](spark/conf/spark-defaults.conf). That file is read by `spark-submit` before the JVM starts. Changing it from Python does nothing. The compose service caps the container at 10GB.
