# Analyzing the tables from the CLI

Spark SQL and the DuckDB shell can both read this warehouse. They do not read it the same way.

Spark SQL uses the Iceberg catalog named `demo`. `SHOW TABLES IN demo.lab` and `demo.lab.events_split.files` are catalog calls. The plan is an `IcebergScan`.

DuckDB has no catalog client in this lab. The shell points at the table directory and calls `iceberg_scan`, `iceberg_metadata`, or `iceberg_snapshots`. The metadata version is the file stem: `v3` is `v3.metadata.json`.

Run `./scripts/run_demo.sh` before either CLI. The tours assume the default filter day, `2024-06-15`. If you changed `FILTER_DAY_OFFSET`, change that date in the SQL files too.

`docker compose up -d` leaves MinIO, Spark, and DuckDB running. On Spark and DuckDB the entrypoint is `keep-alive.sh`. With no arguments it replaces itself with `sleep infinity`, and that sleep is PID 1. `docker compose exec` runs the command you pass beside that sleep. When the command exits, PID 1 is still the sleep, so the container stays up.

[scripts/spark_sql.sh](../scripts/spark_sql.sh) and [scripts/duckdb_cli.sh](../scripts/duckdb_cli.sh) are those `exec` lines. They add `-it` when you are at a terminal.

```bash
docker compose up -d

docker compose exec -it spark bash
docker compose exec -it spark /opt/spark/bin/spark-sql
docker compose exec spark bash /opt/jobs/run_pipeline.sh

docker compose exec -it duckdb bash
docker compose exec -it duckdb duckdb -init /opt/duckdb/cli_init.sql
docker compose exec duckdb python3 /opt/duckdb/compare.py

docker compose exec minio sh
```

Inside `spark-sql`, `SHOW TABLES IN demo.lab` lists the two tables. Inside the DuckDB shell, `cli_init.sql` has already loaded `iceberg` and the MinIO secret, so `iceberg_scan` can run immediately. `compare.py` reads `/out/spark_status.json` and waits while Spark's phase is `monolith`, `monolith_done`, or `split`.

## Spark SQL

[scripts/spark_sql.sh](../scripts/spark_sql.sh) execs `/opt/spark/bin/spark-sql` in the running Spark container. [spark/sql](../spark/sql) is mounted at `/opt/sql`. `spark-defaults.conf` already sets the `demo` catalog, the S3 endpoint, and the MinIO keys.

```bash
./scripts/spark_sql.sh
./scripts/spark_sql.sh -e "SHOW TABLES IN demo.lab"
./scripts/spark_sql.sh -f /opt/sql/tour.sql
```

The tour is [spark/sql/tour.sql](../spark/sql/tour.sql). In order it prints:

1. Every split file's `event_date` min and max, from `readable_metrics` on `demo.lab.events_split.files`. The raw `lower_bounds` map is field id to bytes. `readable_metrics.event_date.lower_bound` is a DATE.
2. The same bounds for the monolith. One file, 2024-01-01 through 2024-06-28.
3. The split files whose bounds contain 2024-06-15. On the current warehouse that is one file, the range 2024-05-24 through 2024-06-28.
4. The snapshot summary (`total-data-files`, `total-records`) and the manifest list path.
5. The manifest file path, its length, and `added_data_files_count`.
6. The eight-group aggregate, including `octet_length(payload)`.
7. `EXPLAIN` of that aggregate.

The physical plan ends in `BatchScan ... IcebergScan`. Two things in that line are the analysis:

- `filters=event_date IS NOT NULL, event_date = 19889`. `19889` is days since 1970-01-01, which is 2024-06-15. The filter was pushed into the scan.
- The bracketed column list. With `octet_length(payload)` in the query the scan is `event_date, category, payload`. `event_id` and `amount` are absent. Drop `payload` from the select list and it leaves the scan too.

That plan does not name the Parquet files it skipped. The file list is the `.files` query above, not `EXPLAIN`.

Useful one-off statements once the shell is open:

```sql
DESCRIBE demo.lab.events_split.files;
DESCRIBE demo.lab.events_split.snapshots;
DESCRIBE demo.lab.events_split.manifests;
SELECT * FROM demo.lab.events_split.history;
```

## DuckDB shell

`pip install duckdb` does not ship a shell. The image installs the official `duckdb` 2.0.1 binary and installs `httpfs` and `iceberg` into that binary's extension cache at build time. [scripts/duckdb_cli.sh](../scripts/duckdb_cli.sh) starts it with [duckdb/cli_init.sql](../duckdb/cli_init.sql), which loads both extensions and creates the MinIO secret. The first result row of a tour is that secret succeeding.

```bash
./scripts/duckdb_cli.sh
./scripts/duckdb_cli.sh -c "SELECT version();"
./scripts/duckdb_cli.sh -bail -f /opt/duckdb/sql/tour.sql
```

The tour is [duckdb/sql/tour.sql](../duckdb/sql/tour.sql).

`iceberg_snapshots` takes `version` and does not take `allow_moved_paths`. `iceberg_scan` and `iceberg_metadata` take both. `allow_moved_paths` is what lets the reader open the `s3://` data files stored in the manifest.

`EXPLAIN` without `ANALYZE` draws the operator tree and does not name files. `EXPLAIN ANALYZE` does. On a run of this tour the count-only plan and the payload plan both said `Total Files Read: 1` and named the same `00004-...parquet` file, the one whose dates are 2024-05-24 through 2024-06-28.

The CLI summary's `Data Read` is not `bytes_scanned` from `compare.py`. They are different counters. On this tour, after the snapshot and manifest queries had already run in the same shell:

- `count(*)` reported `Data Read: 4.4 kB`. Payload is not in that plan.
- `sum(octet_length(payload))` reported `Data Read: 11.8 MB`, HTTP `in: 11.2 MiB`, and `Projections: payload`.

A cold `count(*)` `EXPLAIN ANALYZE` in a new shell, before those metadata queries, reported `Data Read: 82.9 KiB` and 5 GETs. Run the payload statement a second time in the same shell and `Data Read` can collapse, because httpfs cached the object. The filename line is the stable fact. The byte line moves once the cache is warm.

Both tours together:

```bash
./scripts/analyze.sh
```

## What to look at

| Question | Spark SQL | DuckDB shell |
| --- | --- | --- |
| Which files exist, and what dates do they cover? | `demo.lab.events_split.files`, column `readable_metrics.event_date` | `iceberg_metadata(...)` for the file list. Bounds are not in that result; Spark's `.files` has them. |
| Which of those files can contain the filter day? | `WHERE` on `readable_metrics.event_date.lower_bound` / `upper_bound` | `EXPLAIN ANALYZE` of `iceberg_scan`, field `Filename(s)` |
| Was the filter pushed into the scan? | `IcebergScan` `filters=event_date = 19889` | `Filters: event_date = '2024-06-15'::DATE` |
| Did the fat column get read? | `payload` present or absent in the `BatchScan` column list | `Projections: payload`, and a larger `Data Read` on a cold shell |
