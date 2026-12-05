# Data, manifests, and the DuckDB plan

This page is two things at once: the commands that produce the analysis, and the numbers from one finished run. The numbers in the tables are copied from [docs/runs/2026-12-05-256mb](runs/2026-12-05-256mb). That capture is DuckDB 1.5.5, Spark 3.5.5, Iceberg 1.11.0. The scripts in the tree today run DuckDB 2.0.1, Spark 4.1.4, and Iceberg 1.12.0. At `DATA_SIZE_MB=256` the row count, the date bounds, and the eight aggregate rows stay the same. File names change on every write, because Spark puts a new UUID in the path. Byte counters and the peak buffer move with the DuckDB version; the field to read on a current run is named in each section.

`out/` is gitignored. A fresh script run writes there. It does not rewrite `docs/runs/`.

## Run it

From the project root, bring the containers up, then write both tables and print the comparison. `docker compose up -d` leaves Spark and DuckDB running and does not itself write tables. `run_demo.sh` execs the pipeline into the Spark container and starts `compare.py` in the DuckDB container while that write is still going. Compare prints `waiting` until `/out/spark_status.json` says `ready`. Both containers are still up at the end.

```bash
docker compose up -d
DATA_SIZE_MB=256 ./scripts/run_demo.sh
```

`scripts/run_demo.sh` does these steps. After each one, this is the file or the stdout to read:

| Step | Command inside the script | What you should see |
| --- | --- | --- |
| Build | `docker compose build` | Spark and DuckDB images |
| Services | `docker compose up -d` then `docker compose run --rm create-bucket` | `warehouse bucket ready`, then Spark and DuckDB stay up |
| Pipeline | `docker compose exec spark bash /opt/jobs/run_pipeline.sh` | `[status] phase=monolith`, one wide file, then `[status] phase=split`, five files, `files_covering_<day>=1 of 5`, then `phase=ready` |
| Compare | `docker compose exec duckdb python3 /opt/duckdb/compare.py` | `[compare] waiting` while the phase is not `ready`, then side-by-side bytes, eight matching groups, `[compare] passed`, and `out/REPORT.md` |

`compare.py` runs the same SQL on both tables, writes `out/explain_monolith.txt` and `out/explain_split.txt`, then `write_report.py` turns that JSON into `out/REPORT.md`.

If the tables are already in MinIO and `out/layout_report.json` is still there, skip the Spark jobs:

```bash
./scripts/compare_report.sh
```

That execs `compare.py` in the DuckDB container left running by `up`. If `/out/spark_status.json` still says a write is in progress, compare waits. To render the markdown again without scanning:

```bash
docker compose exec -T duckdb python3 /opt/duckdb/write_report.py
```

After the demo, the two CLIs walk the same warehouse and print the plan. Either command is enough; `analyze.sh` runs both.

```bash
./scripts/spark_sql.sh -f /opt/sql/tour.sql
./scripts/duckdb_cli.sh -bail -f /opt/duckdb/sql/tour.sql
./scripts/analyze.sh
```

The captured run passed. Both layouts returned the same eight groups. The monolith scan read 271,487,027 bytes. The split scan read 54,224,734 bytes and named only the one Parquet file whose `event_date` bounds contain 2024-06-15.

## Schema

Both tables are unpartitioned Iceberg v2 tables. Partition spec 0 has no fields. Skipping comes from column bounds, not from Hive-style directories.

The `CREATE TABLE` is in `spark/jobs/common.py`. After the demo, Spark SQL prints the same five columns:

```bash
./scripts/spark_sql.sh -e "DESCRIBE demo.lab.events_split"
```

| Field id | Column | Iceberg type | Why it is here |
| --- | --- | --- | --- |
| 1 | `event_id` | `long` | Seed. Row `n` is `event_id = n` for `n` in `0 .. 524287`. |
| 2 | `event_date` | `date` | Filter and, on the split table, the sort key. |
| 3 | `category` | `int` | Group key. Independent of the filter, so every day still has all eight groups. |
| 4 | `amount` | `double` | A whole number. Sums do not depend on row order and stay exact below 2^53. |
| 5 | `payload` | `binary` | 512 bytes that Snappy cannot collapse. The query touches it, so the scan moves real pages. |

How a row is built:

```text
event_date = 2024-01-01 + (event_id % 180)
category   = floor(event_id / 180) % 8
amount     = (event_id % 10000)          stored as DOUBLE
payload    = 16 salted SHA-256 digests   16 * 32 = 512 bytes
```

`event_id % 180` stripes the dates. Consecutive ids are consecutive days, then the day wraps. A file written in id order therefore contains every day. That is the monolith.

`floor(event_id / 180) % 8` moves slowly. Inside one day the categories cycle, so a date filter does not drop a category. Spark's `/` on integers is floating division; the job uses `floor` so the value is an integer.

There are 524,288 rows and 180 days. `180 * 2912 = 524,160`, so the first 128 offsets appear 2,913 times and offsets 128 through 179 appear 2,912 times. The filter offset is 166, which is in the second group. Spark counted 2,912 rows on that day, 364 in each of the eight categories (`2912 / 8 = 364`). `payload_bytes` for each group is `364 * 512 = 186,368`.

`payload` metrics are turned off (`write.metadata.metrics.column.payload=none`). Iceberg does not store min/max for 512 random bytes. The bounds that matter are the ones on `event_date`.

## What Spark wrote

`run_demo.sh` runs the two Spark jobs back to back. To run one of them again:

```bash
docker compose exec spark /opt/spark/bin/spark-submit /opt/jobs/write_monolith.py
docker compose exec spark /opt/spark/bin/spark-submit /opt/jobs/rewrite_split.py
```

Each job prints a table of `bytes`, `records`, `span_days`, and `event_date`, then writes `out/layout_report.json`. The split job also prints `files_covering_2024-06-15=1 of 5`. That line is the layout check. When `run_demo.sh` has already started compare, DuckDB is still in `waiting` at this point and scans only after the status phase becomes `ready`. Open the JSON for the decoded bounds and the raw hex:

```bash
python3 -m json.tool out/layout_report.json
```

The same bounds, decoded by Spark rather than by the JSON file, come from `spark/sql/tour.sql`:

```bash
./scripts/spark_sql.sh -f /opt/sql/tour.sql
```

The first two selects are `readable_metrics.event_date.lower_bound` and `upper_bound` from `demo.lab.events_split.files` and `demo.lab.events_monolith.files`. The third select keeps only the split files whose bounds contain `DATE '2024-06-15'`. On a 256MB run that select returns one row.

| | Monolith | Split |
| --- | --- | --- |
| Table | `demo.lab.events_monolith` | `demo.lab.events_split` |
| Distribution | `none`, then `coalesce(1)` | `range`, ordered by `event_date` |
| Sort order | none (order id 0) | identity(`event_date`) ASC NULLS FIRST (order id 1) |
| Target file | 2,000 MiB | 64 MiB (`67,108,864`) |
| Row-group flush | 2,000 MiB | 64 MiB |
| Page size | 32 MiB | 1 MiB |
| Files | 1 | 5 |
| Records | 524,288 | 524,288 |
| On-disk bytes | 273,586,380 | 273,660,048 |

The 2,000 MiB ceiling is a 32-bit Parquet limit. A 16 GiB row-group size is rejected by `Integer.parseInt` inside the writer. At 256 MiB of payload the monolith never reaches the ceiling: one task, one row group, one file.

The split job aims each range task at 90% of 64 MiB (`60,397,977` bytes) so the writer rolls one file per task instead of a full file plus a short tail. Five tasks produced five files. Sizes landed between 51.7 MiB and 57.8 MiB because Snappy still saves a little on the integer columns and the last pages do not fill exactly.

Date bounds below are the captured run, from Iceberg's manifest stats in `layout_report.json`. Span is `upper - lower` in days. A new write keeps these dates and record counts and changes the UUID in the file name.

| File | Bytes | Records | `event_date` | Span |
| --- | --- | --- | --- | --- |
| monolith `00000-9-ac170a47-…parquet` | 273,586,380 | 524,288 | 2024-01-01 .. 2024-06-28 | 179 |
| split `00000-3-2c1aa9ff-…` | 51,699,614 | 99,042 | 2024-01-01 .. 2024-02-03 | 33 |
| split `00001-4-…` | 54,737,748 | 104,868 | 2024-02-04 .. 2024-03-10 | 35 |
| split `00002-5-…` | 57,774,735 | 110,694 | 2024-03-11 .. 2024-04-17 | 37 |
| split `00003-6-…` | 54,729,318 | 104,852 | 2024-04-18 .. 2024-05-23 | 35 |
| split `00004-7-…` | 54,718,633 | 104,832 | 2024-05-24 .. 2024-06-28 | 35 |

Only `00004` contains 2024-06-15. The other four split files fail the manifest min/max test and are not opened.

`event_id` still runs almost the full id domain inside every split file (file 0 is `0 .. 524193`, file 4 is `144 .. 524159`). That is the stripe: after sorting by `event_date`, each day-range still holds ids from many cycles of the 180-day wrap. A filter on `event_id` would not skip these files. The lab's filter is the column that was sorted.

Parquet footers, read back by DuckDB `parquet_metadata` inside `compare.py`, agree with the manifest. Each file has one row group. The monolith row group is 273,576,863 compressed bytes and the same 180-day span. The split row groups are 51,688,751 / 54,726,174 / 57,762,714 / 54,717,744 / 54,707,059 compressed bytes, a few kilobytes under the object size because the object includes the footer. After a comparison those rows are `row_groups` in `out/compare_result.json`, and `out/REPORT.md` reprints them under "Row groups in the footers".

## Metadata versions and the two Avro files

Iceberg does not update a Parquet file in place. A commit writes a new `vN.metadata.json`. `version-hint.text` is one byte, the current version number, for the Hadoop catalog.

List the objects the commits left in MinIO. MinIO is already up from `docker compose up -d`. The `create-bucket` image is the one with `mc`; this starts that client, lists the bucket, and removes the container. It prints every data file, metadata JSON, manifest, and manifest list, with sizes:

```bash
docker compose run --rm --no-deps --entrypoint /bin/sh create-bucket -c '
mc alias set local http://minio:9000 admin password
mc ls --recursive local/warehouse/iceberg/lab
'
```

The captured listing is `warehouse_objects.json`. Sizes of the metadata files do not change with the UUID of the Parquet files; the Parquet sizes at 256MB match the table above.

`events_monolith` on that capture:

| File | Bytes | Snapshot | What it is |
| --- | --- | --- | --- |
| `v1.metadata.json` | 1,535 | none (`current-snapshot-id = -1`) | `CREATE TABLE`. Sort order 0 is empty. |
| `v2.metadata.json` | 2,654 | `2223880865348174918` | The append. Summary: `added-data-files=1`, `added-records=524288`, `added-files-size=273586380`, `manifests-created=1`. |

`events_split`:

| File | Bytes | Snapshot | What it is |
| --- | --- | --- | --- |
| `v1.metadata.json` | 1,528 | none | `CREATE TABLE`. Same schema, still unsorted. |
| `v2.metadata.json` | 1,752 | none | `ALTER TABLE … WRITE ORDERED BY event_date`. Sort order 1 is added and becomes the default. No data file yet. |
| `v3.metadata.json` | 2,863 | `4235175110293282955` | The append. Summary: `added-data-files=5`, `added-records=524288`, `added-files-size=273660048`. |

DuckDB is pointed at a version on purpose: `iceberg_scan(..., version='v2')` for the monolith and `version='v3'` for the split. The argument is the file stem. Passing the `metadata.json` path as the table root is the wrong shape for this extension.

Read the snapshot and the manifest entries from the shell. `iceberg_snapshots` does not take `allow_moved_paths`. `iceberg_metadata` does. These two statements are the start of `duckdb/sql/tour.sql`:

```bash
./scripts/duckdb_cli.sh -bail -c "
SELECT operation, summary['total-data-files'] AS data_files, summary['total-records'] AS records, manifest_list
FROM iceberg_snapshots('s3://warehouse/iceberg/lab/events_split', version = 'v3');
"
./scripts/duckdb_cli.sh -bail -c "
SELECT file_path, record_count, status
FROM iceberg_metadata('s3://warehouse/iceberg/lab/events_split', version = 'v3', allow_moved_paths = true)
ORDER BY file_path;
"
```

A current 256MB warehouse prints `append`, `data_files = 5`, `records = 524288`, and five `ADDED` Parquet paths. Spark SQL prints the same snapshot through the catalog. That select is in the tour:

```sql
SELECT operation,
       summary['total-data-files'] AS data_files,
       summary['total-records'] AS records,
       manifest_list
FROM demo.lab.events_split.snapshots;
```

A current snapshot points at one manifest list. The manifest list points at one manifest. The manifest lists the data files. The captured chain was:

```text
v2.metadata.json
  snapshot 2223880865348174918
    manifest list  snap-2223880865348174918-1-f4fe5577-….avro     4,458 bytes
      manifest     f4fe5577-…-m0.avro                            7,615 bytes
        1 Parquet file, status ADDED, content DATA, 524,288 rows

v3.metadata.json
  snapshot 4235175110293282955
    manifest list  snap-4235175110293282955-1-d3b87cb2-….avro     4,455 bytes
      manifest     d3b87cb2-…-m0.avro                            7,829 bytes
        5 Parquet files, each status ADDED, content DATA
```

`iceberg_metadata()` returns the manifest path, sequence number, content kind, status, file path, format, and record count. It does not return column bounds. The bounds live in the same manifest and are what Spark's `table.files` exposes; those decoded bounds are the `lower_bounds` / `upper_bounds` objects in `layout_report.json`.

The bound bytes are little-endian. Field id 2 is the date, days since 1970-01-01:

| Hex | Days | Date |
| --- | --- | --- |
| `0b4d0000` | 19,723 | 2024-01-01 |
| `9b4d0000` | 19,867 | 2024-05-24 |
| `be4d0000` | 19,902 | 2024-06-28 |

The monolith file's date bounds are `0b4d0000 .. be4d0000`. Split file `00004`'s date bounds are `9b4d0000 .. be4d0000`. Field id 5 never appears, because payload metrics are off. Spark's `EXPLAIN` prints that same day count as `event_date = 19889`. `19889` is 2024-06-15. The tour's `EXPLAIN` is where that number shows up.

## What DuckDB pushdown means here

The comparison SQL is one statement, twice. `compare.py` fills in the table root and the version. This is the split form:

```sql
SELECT category,
       count(*) AS row_count,
       sum(amount) AS amount_sum,
       sum(octet_length(payload)) AS payload_bytes
FROM iceberg_scan(
    's3://warehouse/iceberg/lab/events_split',
    version = 'v3',
    allow_moved_paths = true
)
WHERE event_date = DATE '2024-06-15'
GROUP BY category
ORDER BY category
```

`./scripts/compare_report.sh` runs it on both tables and writes the plans to `out/explain_monolith.txt` and `out/explain_split.txt`. `out/REPORT.md` is the same run in sentences. On DuckDB 2.0.1 the shell tour's `EXPLAIN ANALYZE` is the interactive view of the split side: `Total Files Read`, `Filename(s)`, and `Projections`.

Three different skips show up in one `EXPLAIN ANALYZE`. They are not the same mechanism.

1. **Manifest file pruning.** DuckDB reads `metadata.json`, then the manifest list, then the manifest. For `event_date = DATE '2024-06-15'` it keeps a data file only when the file's date bounds contain that day. This happens before the Parquet footer is read. The monolith has one file and its bounds cover every day, so the file is opened. The split manifest has five files and only `00004` matches, so the other four paths never become HTTP GETs of Parquet. In the shell, that is one path under `Filename(s)`.

2. **Row-group pruning.** After a file is opened, the footer min/max can drop a row group. In this run each file has one row group, and that row group's span is the file's span. The opened split file still matches, so its single row group is read. There is nothing inside the file to skip. The saving is the four files that were never opened. The shell prints `Row Groups Scanned: 1 / 1` for that opened file.

3. **Projection pushdown.** The scan's `Projections` list is `category`, `amount`, `payload` when the query calls `octet_length(payload)`. `event_id` is not on it. `event_date` is the filter, not a selected column. Without `payload` in the query, DuckDB skips the fat column and the byte counts collapse onto the small columns, which hides the layout effect. `count(*) * 512` would also skip the column. The tour runs `EXPLAIN ANALYZE` on `count(*)` and then on `sum(octet_length(payload))` so those two plans sit next to each other. On a warm shell the count plan's `Data Read` was 4.4 kB; the payload plan's `Data Read` was 11.8 MB, with `Projections: payload`. A cold `count(*)` in a new shell, before the metadata queries, read 82.9 KiB and issued 5 GETs. Run the payload statement again in the same shell and `Data Read` can collapse, because httpfs cached the object. The filename line does not.

The CLI summary's `Data Read` is not the `bytes_scanned` counter `compare.py` asserts. On DuckDB 2.0.1 the assertion reads `query.total_bytes_scanned` in the explain JSON, which for this dataset was 271,477,514 on the monolith and 54,213,164 on the split. The 1.5.5 capture stored the same idea as root `total_bytes_read`: 271,487,027 and 54,224,734.

The filter is pushed into the scan. Both 1.5.5 plans carry:

```text
Filters: event_date='2024-06-15'::DATE
```

Rows that fail the filter do not reach the aggregate. The scan's `operator_cardinality` is 2,912 on both sides, and `HASH_GROUP_BY` emits 8 rows.

## The plan, before and after

Both queries use a fresh DuckDB connection, `threads=4`, `memory_limit='4GB'`. `compare.py` opens one connection per layout so the monolith's buffer pool cannot leak into the split measurement. The operator tree on the 1.5.5 capture is:

```text
EXPLAIN_ANALYZE
  ORDER_BY            iceberg_scan.category ASC
    HASH_GROUP_BY     groups #0
                      aggregates count_star(), sum(#1), sum(#2)
      PROJECTION      category, amount, octet_length(payload)
        ICEBERG_SCAN  projections category, amount, payload
                      filter event_date = 2024-06-15
```

`#0` is `category`, `#1` is `amount`, `#2` is `octet_length(payload)`. The aggregate does not care which layout produced the 2,912 rows. That is why the eight output rows match exactly. They are also what the Spark job counted, and what both CLI tours print for the filter day.

| category | rows | sum(amount) | sum(octet_length(payload)) |
| --- | --- | --- | --- |
| 0 | 364 | 1,805,464 | 186,368 |
| 1 | 364 | 1,810,984 | 186,368 |
| 2 | 364 | 1,816,504 | 186,368 |
| 3 | 364 | 1,822,024 | 186,368 |
| 4 | 364 | 1,797,544 | 186,368 |
| 5 | 364 | 1,803,064 | 186,368 |
| 6 | 364 | 1,808,584 | 186,368 |
| 7 | 364 | 1,814,104 | 186,368 |

What changed is the scan. These are the 1.5.5 fields. On 2.0.1, read `bytes_scanned` and `system.peak_buffer_memory` in `out/explain_*.txt` instead of the root names in this table. `out/REPORT.md` already picks the field the running DuckDB filled in.

| | Monolith `v2` | Split `v3` |
| --- | --- | --- |
| `total_bytes_read` | 271,487,027 | 54,224,734 |
| `Total Files Read` | 1 | 1 |
| File named by the scan | `events_monolith/data/00000-9-ac170a47-…parquet` | `events_split/data/00004-7-2c1aa9ff-…parquet` |
| `system_peak_buffer_memory` | 599,653,136 | 119,380,680 |
| Scan `operator_timing` | 0.140 s | 0.027 s |
| Query `latency` | 0.148 s | 0.033 s |
| `EXTERNAL_FILE_CACHE` after the scan | 271,765,504 | 54,308,864 |
| Scan `operator_cardinality` | 2,912 | 2,912 |
| `HASH_GROUP_BY` `operator_cardinality` | 8 | 8 |

54,224,734 / 271,487,027 is 0.200. The split scan read one fifth of the bytes, which is the one file out of five whose bounds match. The named file is the May 24–June 28 file. The other four split paths are absent from `Filename(s)`.

DuckDB 1.5.5 did not print `Total Files Skipped` on this plan. `files_skipped` in the comparison JSON is null for that reason. The skip is the missing filenames plus the byte count, not a separate counter.

`operator_rows_scanned` is 2,097,152 on both scans in that 1.5.5 JSON. That is `524,288 * 4`, the full table times four columns, and it did not shrink when four files were pruned. It is not evidence of how much data moved. The counters that did change are `total_bytes_read`, the filename list, the scan CPU time, the peak buffer, and `EXTERNAL_FILE_CACHE`. DuckDB 2.0.1's `rows_scanned` on the scan is 2,912, the rows that passed the filter, so that counter matches on both layouts too. Bytes and `Filename(s)` are still the proof.

The planner's `Estimated Cardinality` on the scan is 104,857 on both plans (`524,288 / 5 = 104,857.6`). `HASH_GROUP_BY` estimates 95,036. The actual scan cardinality is 2,912 and the actual group count is 8. The estimate did not know the date filter's selectivity. File pruning still happened, because the filter was attached to `ICEBERG_SCAN` and the manifest bounds were consulted. The estimate is not the proof.

Spark's `EXPLAIN` of the same aggregate does not name files either. It does show the pushed filter and the projected columns. Look for `IcebergScan` and `filters=event_date = 19889` at the bottom of the Spark tour.

## Memory, separately from bytes read

`total_bytes_read` on the 1.5.5 plan is compressed data pulled from MinIO. `system_peak_buffer_memory` is the high-water mark of decompressed pages and operator buffers. `EXTERNAL_FILE_CACHE` after the query sits next to the compressed byte count (271,765,504 next to 271,487,027; 54,308,864 next to 54,224,734). The cache is holding the file bytes. The peak is larger because Snappy pages expand: 599,653,136 / 271,487,027 and 119,380,680 / 54,224,734 are both about 2.2.

Those three numbers are in `out/compare_result.json` after `./scripts/compare_report.sh`: `bytes_read`, `peak_buffer_bytes`, and `memory_after.top` where `tag` is `EXTERNAL_FILE_CACHE`. `out/REPORT.md` prints them in "What DuckDB measured".

The peak is not the row-group size. The monolith row group is 273,576,863 compressed bytes and the peak buffer is 600 MB, not a multi-gigabyte allocation of the whole stripe. DuckDB decompresses a page at a time. The monolith pages were written at 32 MiB and the split pages at 1 MiB, so the monolith working set is both "the only row group matches, so every page of `payload` is decompressed" and "each of those pages is large." The split working set is the pages of one ~55 MB file.

The comparison script asserts the byte ratio and the matching aggregates. It prints the peak buffer and does not fail the run on it. Buffer accounting moves between DuckDB builds; the file list and the byte count are the stable evidence.

## Where each result is written

| Path | Produced by | What it is |
| --- | --- | --- |
| `out/spark_status.json` | `write_status` in the Spark jobs, and `run_pipeline.sh` before the first submit | `monolith`, `monolith_done`, `split`, `ready`, or `failed`. `compare.py` waits on the first three |
| `out/layout_report.json` | `write_monolith.py`, then `rewrite_split.py` | Paths, sizes, decoded bounds, raw hex |
| `out/compare_result.json` | `compare.py` | Bytes, files opened, peak buffer, cache, aggregates, footer row groups |
| `out/explain_monolith.txt`, `out/explain_split.txt` | `compare.py` | `EXPLAIN ANALYZE` for each layout |
| `out/REPORT.md` | `write_report.py`, called at the end of `compare.py` | The same run as a page |
| Spark stdout | `./scripts/spark_sql.sh -f /opt/sql/tour.sql` | `.files` bounds, the one matching file, snapshot, manifest, `EXPLAIN` |
| DuckDB stdout | `./scripts/duckdb_cli.sh -bail -f /opt/duckdb/sql/tour.sql` | Snapshot, manifest entries, `EXPLAIN ANALYZE`, the eight groups |

The captured copies of one 1.5.5 run:

| Path | What it is |
| --- | --- |
| [comparison.json](runs/2026-12-05-256mb/comparison.json) | Bytes, files opened, peak buffer, cache, aggregates, footer row groups |
| [layout_report.json](runs/2026-12-05-256mb/layout_report.json) | Spark's inventory: paths, sizes, decoded bounds, raw hex |
| [explain_monolith.json](runs/2026-12-05-256mb/explain_monolith.json) | `EXPLAIN ANALYZE` JSON for the monolith query |
| [explain_split.json](runs/2026-12-05-256mb/explain_split.json) | `EXPLAIN ANALYZE` JSON for the split query |
| [iceberg_metadata.json](runs/2026-12-05-256mb/iceberg_metadata.json) | `iceberg_metadata()` rows: one manifest, one or five data files |
| [metadata_versions.json](runs/2026-12-05-256mb/metadata_versions.json) | What `v1`, `v2`, and `v3` each committed |
| [warehouse_objects.json](runs/2026-12-05-256mb/warehouse_objects.json) | `mc ls` sizes for data files, manifests, and metadata |

A later `./scripts/run_demo.sh` rewrites `out/` and does not rewrite `docs/runs/`. Compare your stdout and `out/REPORT.md` with the tables above. Dates, record counts, and the eight groups should match. The UUID in each Parquet path will not.
