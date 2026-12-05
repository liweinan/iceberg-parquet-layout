-- What the Iceberg metadata says, then the same filter the lab measures.
-- The date is the lab default. Change it if FILTER_DAY_OFFSET was not 166.
-- iceberg_snapshots does not take allow_moved_paths. iceberg_scan and
-- iceberg_metadata do, because the Parquet paths are s3:// URIs.

.bail on
.headers on

.print ''
.print '== snapshots (events_split, metadata v3)'
SELECT sequence_number,
       snapshot_id,
       operation,
       summary['total-data-files'] AS data_files,
       summary['total-records'] AS records,
       manifest_list
FROM iceberg_snapshots(
    's3://warehouse/iceberg/lab/events_split',
    version = 'v3'
);

.print ''
.print '== manifest entries (one row per data file)'
SELECT regexp_extract(file_path, '[^/]+$', 0) AS file_name,
       record_count,
       status
FROM iceberg_metadata(
    's3://warehouse/iceberg/lab/events_split',
    version = 'v3',
    allow_moved_paths = true
)
ORDER BY file_name;

.print ''
.print '== rows on the filter day'
SELECT count(*) AS filter_rows
FROM iceberg_scan(
    's3://warehouse/iceberg/lab/events_split',
    version = 'v3',
    allow_moved_paths = true
)
WHERE event_date = DATE '2024-06-15';

.print ''
.print '== explain analyze, count only. Payload is not in the plan, so Data Read stays small.'
.print '== Total Files Read and Filename(s) are the file prune.'
EXPLAIN ANALYZE
SELECT count(*)
FROM iceberg_scan(
    's3://warehouse/iceberg/lab/events_split',
    version = 'v3',
    allow_moved_paths = true
)
WHERE event_date = DATE '2024-06-15';

.print ''
.print '== explain analyze, payload included. Same filename. Data Read is larger.'
.print '== Run the tour twice in one shell and Data Read can collapse: httpfs cached the file.'
EXPLAIN ANALYZE
SELECT sum(octet_length(payload))
FROM iceberg_scan(
    's3://warehouse/iceberg/lab/events_split',
    version = 'v3',
    allow_moved_paths = true
)
WHERE event_date = DATE '2024-06-15';

.print ''
.print '== aggregate, payload included so the fat column is scanned'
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
ORDER BY category;
