# Data, manifests, and the DuckDB plan

This page is the measured run on DuckDB 1.5.5, Spark 3.5.5, and Iceberg 1.11.0. Every number below is copied from [docs/runs/2026-12-05-256mb](runs/2026-12-05-256mb). A current `./scripts/run_demo.sh` uses DuckDB 2.0.1, Spark 4.1.4, and Iceberg 1.12.0, and the container writes a fresh `out/REPORT.md` from that run. `out/` is gitignored. The committed JSON on this page is the 1.5.5 capture.

The check passed. Both layouts returned the same eight groups. The monolith scan read 271,487,027 bytes. The split scan read 54,224,734 bytes and named only the one Parquet file whose `event_date` bounds contain 2024-06-15.

## Schema

Both tables are unpartitioned Iceberg v2 tables. Partition spec 0 has no fields. Skipping comes from column bounds, not from Hive-style directories.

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

Date bounds, from Iceberg's manifest stats in `layout_report.json`. Span is `upper - lower` in days.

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

Parquet footers, read back by DuckDB `parquet_metadata`, agree with the manifest. Each file has one row group. The monolith row group is 273,576,863 compressed bytes and the same 180-day span. The split row groups are 51,688,751 / 54,726,174 / 57,762,714 / 54,717,744 / 54,707,059 compressed bytes, a few kilobytes under the object size because the object includes the footer.

## Metadata versions and the two Avro files

Iceberg does not update a Parquet file in place. A commit writes a new `vN.metadata.json`. `version-hint.text` is one byte, the current version number, for the Hadoop catalog.

`events_monolith`:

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

A current snapshot points at one manifest list. The manifest list points at one manifest. The manifest lists the data files.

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

`iceberg_metadata()` in this DuckDB build returns the manifest path, sequence number, content kind, status, file path, format, and record count. It does not return column bounds. The bounds live in the same manifest and are what Spark's `table.files` exposes; those decoded bounds are the `lower_bounds` / `upper_bounds` objects in `layout_report.json`.

The bound bytes are little-endian. Field id 2 is the date, days since 1970-01-01:

| Hex | Days | Date |
| --- | --- | --- |
| `0b4d0000` | 19,723 | 2024-01-01 |
| `9b4d0000` | 19,867 | 2024-05-24 |
| `be4d0000` | 19,902 | 2024-06-28 |

The monolith file's date bounds are `0b4d0000 .. be4d0000`. Split file `00004`'s date bounds are `9b4d0000 .. be4d0000`. Field id 5 never appears, because payload metrics are off.

Object sizes for every key under `warehouse/iceberg/lab/` are in `warehouse_objects.json`.

## What DuckDB pushdown means here

Three different skips show up in one `EXPLAIN ANALYZE`. They are not the same mechanism.

1. **Manifest file pruning.** DuckDB reads `metadata.json`, then the manifest list, then the manifest. For `event_date = DATE '2024-06-15'` it keeps a data file only when the file's date bounds contain that day. This happens before the Parquet footer is read. The monolith has one file and its bounds cover every day, so the file is opened. The split manifest has five files and only `00004` matches, so the other four paths never become HTTP GETs of Parquet.

2. **Row-group pruning.** After a file is opened, the footer min/max can drop a row group. In this run each file has one row group, and that row group's span is the file's span. The opened split file still matches, so its single row group is read. There is nothing inside the file to skip. The saving is the four files that were never opened.

3. **Projection pushdown.** The scan's `Projections` list is `category`, `amount`, `payload`. `event_id` is not on it. `event_date` is the filter, not a selected column. `payload` is on the list because the SQL calls `octet_length(payload)`. Without that call, DuckDB would skip the fat column and the byte counts would collapse onto the small columns, which would hide the layout effect. `count(*) * 512` would also skip the column.

The filter is pushed into the scan. Both plans carry:

```text
Filters: event_date='2024-06-15'::DATE
```

Rows that fail the filter do not reach the aggregate. The scan's `operator_cardinality` is 2,912 on both sides, and `HASH_GROUP_BY` emits 8 rows.

## The plan, before and after

Both queries use a fresh DuckDB connection, `threads=4`, `memory_limit='4GB'`. The operator tree is the same shape:

```text
EXPLAIN_ANALYZE
  ORDER_BY            iceberg_scan.category ASC
    HASH_GROUP_BY     groups #0
                      aggregates count_star(), sum(#1), sum(#2)
      PROJECTION      category, amount, octet_length(payload)
        ICEBERG_SCAN  projections category, amount, payload
                      filter event_date = 2024-06-15
```

`#0` is `category`, `#1` is `amount`, `#2` is `octet_length(payload)`. The aggregate does not care which layout produced the 2,912 rows. That is why the eight output rows match exactly:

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

What changed is the scan.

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

`operator_rows_scanned` is 2,097,152 on both scans. That is `524,288 * 4`, the full table times four columns, and it did not shrink when four files were pruned. It is not evidence of how much data moved. The counters that did change are `total_bytes_read`, the filename list, the scan CPU time, the peak buffer, and `EXTERNAL_FILE_CACHE`.

The planner's `Estimated Cardinality` on the scan is 104,857 on both plans (`524,288 / 5 = 104,857.6`). `HASH_GROUP_BY` estimates 95,036. The actual scan cardinality is 2,912 and the actual group count is 8. The estimate did not know the date filter's selectivity. File pruning still happened, because the filter was attached to `ICEBERG_SCAN` and the manifest bounds were consulted. The estimate is not the proof.

## Memory, separately from bytes read

`total_bytes_read` is compressed data pulled from MinIO. `system_peak_buffer_memory` is the high-water mark of decompressed pages and operator buffers. `EXTERNAL_FILE_CACHE` after the query sits next to the compressed byte count (271,765,504 next to 271,487,027; 54,308,864 next to 54,224,734). The cache is holding the file bytes. The peak is larger because Snappy pages expand: 599,653,136 / 271,487,027 and 119,380,680 / 54,224,734 are both about 2.2.

The peak is not the row-group size. The monolith row group is 273,576,863 compressed bytes and the peak buffer is 600 MB, not a multi-gigabyte allocation of the whole stripe. DuckDB decompresses a page at a time. The monolith pages were written at 32 MiB and the split pages at 1 MiB, so the monolith working set is both "the only row group matches, so every page of `payload` is decompressed" and "each of those pages is large." The split working set is the pages of one ~55 MB file.

The comparison script asserts the byte ratio and the matching aggregates. It prints the peak buffer and does not fail the run on it. Buffer accounting moves between DuckDB builds; the file list and the byte count are the stable evidence.

## Files

| Path | What it is |
| --- | --- |
| [comparison.json](runs/2026-12-05-256mb/comparison.json) | Bytes, files opened, peak buffer, cache, aggregates, footer row groups |
| [layout_report.json](runs/2026-12-05-256mb/layout_report.json) | Spark's inventory: paths, sizes, decoded bounds, raw hex |
| [explain_monolith.json](runs/2026-12-05-256mb/explain_monolith.json) | `EXPLAIN ANALYZE` JSON for the monolith query |
| [explain_split.json](runs/2026-12-05-256mb/explain_split.json) | `EXPLAIN ANALYZE` JSON for the split query |
| [iceberg_metadata.json](runs/2026-12-05-256mb/iceberg_metadata.json) | `iceberg_metadata()` rows: one manifest, one or five data files |
| [metadata_versions.json](runs/2026-12-05-256mb/metadata_versions.json) | What `v1`, `v2`, and `v3` each committed |
| [warehouse_objects.json](runs/2026-12-05-256mb/warehouse_objects.json) | `mc ls` sizes for data files, manifests, and metadata |

A later `./scripts/run_demo.sh` rewrites `out/` and does not rewrite this directory. If you need a second captured run, copy the new `out/*.json` and the MinIO listing beside this one and cite that copy.
