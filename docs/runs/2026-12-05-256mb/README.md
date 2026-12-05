# Captured run, DATA_SIZE_MB=256, 2026-12-05

DuckDB 1.5.5, Spark 3.5.5, Iceberg 1.11.0. The narrative that cites these files is [docs/DATA_AND_EXECUTION.md](../../DATA_AND_EXECUTION.md).

| File | Contents |
| --- | --- |
| `comparison.json` | Side-by-side bytes read, files opened, peak buffer, file cache, aggregates, Parquet row groups |
| `layout_report.json` | Iceberg file inventory and `event_date` bounds, including the raw little-endian hex |
| `explain_monolith.json` | `EXPLAIN ANALYZE` for `events_monolith` at metadata `v2` |
| `explain_split.json` | `EXPLAIN ANALYZE` for `events_split` at metadata `v3` |
| `iceberg_metadata.json` | Manifest path and data-file rows from `iceberg_metadata()` |
| `metadata_versions.json` | What each `vN.metadata.json` committed |
| `warehouse_objects.json` | Object sizes from `mc ls` of `warehouse/iceberg/lab` |

`comparison.json` records `passed: true`. The monolith scan read 271,487,027 bytes from the single file. The split scan read 54,224,734 bytes and named only `00004-7-2c1aa9ff-…parquet`, the file whose bounds are 2024-05-24 through 2024-06-28.
