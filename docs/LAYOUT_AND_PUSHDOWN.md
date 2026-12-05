# Layout and pushdown

This lab is about how much of a Parquet table a selective query has to touch. The SQL does not change. The layout of the files does.

The 2026-12-05 `DATA_SIZE_MB=256` run is written up, with the JSON it was measured from, in [DATA_AND_EXECUTION.md](DATA_AND_EXECUTION.md). This page is the mechanism. That page is the evidence.

## The pieces of a Parquet file

A Parquet file is not one blob of rows.

- A **row group** is a horizontal stripe of rows. The footer stores, for every column in that stripe, a min and a max. A reader that knows those bounds can skip the whole stripe.
- A **column chunk** is one column inside one row group. Columns are stored separately, so a query that never mentions `payload` does not read `payload`. That is projection pushdown.
- A **page** is a slice of a column chunk, often about 1MB. The reader decompresses a page into a buffer and then moves on. It does not allocate the whole file first.

Predicate pushdown is the min/max test. It happens before decompression of the column chunk. If the test fails, the chunk is skipped. If the test passes, every page in that chunk is decompressed, including rows that the filter will throw away afterwards.

So the cost of `WHERE event_date = DATE '2024-06-15'` is decided by how wide the min/max is on the row groups the reader is willing to open. A row group whose dates run from January through June matches the filter. A row group whose dates are a single week of March does not, and its pages stay on object storage.

## Why a small file is not automatically a cheap file

Take a 1GB file of unsorted events and cut it into sixteen 64MB files without sorting. Each small file is a random sample of the same 180 days. Each footer says `event_date` min = 2024-01-01 and max = 2024-06-28. The filter matches every file. DuckDB opens all sixteen. You paid for more footers and got no skipping.

The rewrite in `rewrite_split.py` does two different things, and both are required:

1. **Cluster the key.** `WRITE ORDERED BY event_date` plus `write.distribution-mode=range` makes Spark range-shuffle into `spark.sql.shuffle.partitions` tasks and sort inside each task. File A holds the earliest dates, file B the next dates, and so on.
2. **Cap the file.** `write.target-file-size-bytes=67108864` is the roll ceiling. The job sets the shuffle partition count from the monolith's size so each task receives about 90% of 64MB. One task then writes one file, and that file's min/max covers only its slice of dates.

The 90% factor is deliberate. Iceberg rolls a new file when the current one crosses the ceiling. A task that is handed 65MB writes a 64MB file and a 1MB leftover. Sizing the slice under the ceiling avoids that leftover. The files land a little under 64MB. The property you set is still 64MB; it is a ceiling, not a promise that every object is exactly that size. One short tail is allowed.

`spark.sql.adaptive.enabled` is off. Adaptive execution likes to merge small shuffle partitions. Merging two range partitions glues two date slices into one file and widens the min/max. The partition count would no longer mean "about one 64MB file".

The split table is **not** `PARTITIONED BY (event_date)`. A partition spec would also skip files, by directory. This lab leaves the table unpartitioned so the skip comes from column statistics in the Parquet footer and in the Iceberg manifest. That is the mechanism you still have when the column you filter on is not a partition column.

## The monolith, on purpose

`write_monolith.py` builds `event_date` as `event_id % 180` days after 2024-01-01. Consecutive ids are different days. Nothing sorts them.

`coalesce(1)` feeds Iceberg one partition. The table properties set the target file size and the row-group size to 2000MiB, which is larger than the default dataset, and set `write.distribution-mode=none` so Iceberg does not shuffle that partition apart. One task, one file, one row group. The row-group min/max covers all 180 days. The ceiling is 2000MiB rather than something huge because Parquet stores the row-group size as a 32-bit integer; a 16GiB value is rejected by `Integer.parseInt`.

The page size on that file is 32MB (`write.parquet.page-size-bytes`). The row-group size is only the boundary at which a new set of statistics is published. It is not a 2000MiB allocation. The writer flushes a page at 32MB. DuckDB later decompresses one such page at a time. The split files keep 1MB pages, which is the Iceberg default.

Payload bytes are 16 salted SHA-256 digests, 32 bytes each. Snappy is the codec on both tables. A repeated string would shrink by an order of magnitude and `DATA_SIZE_MB` would be a lie. Random digests give Snappy almost nothing to do, so the object size stays near the payload size.

## What Iceberg adds on top of the footer

The Parquet footer is enough for a reader that has already opened the file. Iceberg copies those bounds into the manifest, one row per data file (`lower_bounds` / `upper_bounds` on `{table}.files`). A planner that trusts the manifest can discard a file before the GET of that file's footer.

DuckDB's `iceberg_scan` is pointed at the table directory, with `version` set to the metadata file stem:

```text
s3://warehouse/iceberg/lab/events_split/metadata/v1.metadata.json
                                    table root  ^^^^^^^^^^^^^^^^
                                    version = v1
```

Passing the `metadata.json` path itself is wrong for this function. DuckDB treats the path you give it as the table root and then looks for `metadata/{version}.metadata.json` underneath. `allow_moved_paths = true` lets it open the `s3://` paths Spark wrote.

`compare.py` records three numbers from `EXPLAIN ANALYZE` (and from the JSON profile when the text plan does not carry them):

- **bytes read** — column-chunk bytes that were actually pulled. This is the number the script asserts on. The split scan must be under half the monolith scan. A one-day filter against ~16 clustered files is far under that bar; half is just the tripwire.
- **files read / files skipped** — how many data files the scan accepted. When DuckDB reports a file count, the script also requires the split scan to open fewer files than the table contains.
- **duckdb_memory()** before and after the scan — the buffer pool, not an allocation the size of the object. This is printed and stored. It is not an assertion. A large monolith page can raise the pool. A pool that stays modest while bytes read stay huge is still a successful demonstration of pushdown: the engine streamed the pages, and it streamed all of them because no statistic let it stop.

The two scans use two connections. One shared connection would keep the monolith's pages in the buffer pool and make the split measurement look worse than the query was.

`SET threads=4` on both connections. Threads change how fast a scan runs. They do not change which files contain 2024-06-15.

## What the script refuses to call a success

Spark checks the layout before DuckDB runs:

- The monolith has one or two data files, and each file's `event_date` span covers the whole 180-day domain.
- The split table has the same row count, at least two files, and every file but a short tail sits between 32MB and 96MB.
- No split file covers more than half of the date domain.
- Only a few split files contain the filter day.

DuckDB then checks that the SQL result matches and that the split scan reads significantly fewer bytes. A rewrite that "made small files" but left every file covering every day fails these checks. That failure is the lesson, not a flake.

## Experiments

- Remove `sum(octet_length(payload))` from `duckdb/compare.py` and run `./scripts/compare_report.sh`. Byte counts drop on both sides. The ratio can remain, but you are no longer moving the column that makes the file large.
- Change `write.distribution-mode` to `none` in `split_table_properties` and skip the `WRITE ORDERED BY`. You get small files whose bounds still span all 180 days. The Spark assertion on the date span should fail before DuckDB runs.
- Raise `DATA_SIZE_MB`. Give the Docker VM more than the 10GB container cap if the Spark heap starts to thrash. Heap itself is `spark.driver.memory` in `spark/conf/spark-defaults.conf`, and `spark-submit` reads that before the JVM exists.
- Point `FILTER_DAY_OFFSET` at another day (`0` through `179`) and exec `write_monolith.py`, then `rewrite_split.py`, into the running Spark container. The split files that contain the new day are a different subset. The monolith still cannot skip. The tours hard-code `2024-06-15`; change that date in the SQL files too.
