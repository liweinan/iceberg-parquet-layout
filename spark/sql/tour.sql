-- Iceberg metadata tables, then the filter the lab measures.
-- The catalog is `demo` (spark.sql.defaultCatalog). The namespace is `lab`.
-- The date is the lab default. Change it if FILTER_DAY_OFFSET was not 166.
--
-- readable_metrics decodes the manifest bounds. lower_bounds itself is a
-- map of field id to raw bytes; this struct is the form you can compare
-- to a DATE.

SELECT 'split file bounds' AS section;

SELECT substring_index(file_path, '/', -1) AS file_name,
       record_count,
       file_size_in_bytes,
       readable_metrics.event_date.lower_bound AS event_date_min,
       readable_metrics.event_date.upper_bound AS event_date_max
FROM demo.lab.events_split.files
ORDER BY event_date_min;

SELECT 'monolith file bounds' AS section;

SELECT substring_index(file_path, '/', -1) AS file_name,
       record_count,
       file_size_in_bytes,
       readable_metrics.event_date.lower_bound AS event_date_min,
       readable_metrics.event_date.upper_bound AS event_date_max
FROM demo.lab.events_monolith.files;

SELECT 'split files whose bounds contain 2024-06-15' AS section;

SELECT substring_index(file_path, '/', -1) AS file_name,
       readable_metrics.event_date.lower_bound AS event_date_min,
       readable_metrics.event_date.upper_bound AS event_date_max
FROM demo.lab.events_split.files
WHERE readable_metrics.event_date.lower_bound <= DATE '2024-06-15'
  AND readable_metrics.event_date.upper_bound >= DATE '2024-06-15';

SELECT 'split snapshot' AS section;

SELECT operation,
       summary['total-data-files'] AS data_files,
       summary['total-records'] AS records,
       manifest_list
FROM demo.lab.events_split.snapshots;

SELECT 'split manifests' AS section;

SELECT path,
       length,
       added_data_files_count
FROM demo.lab.events_split.manifests;

SELECT 'filter aggregate' AS section;

SELECT category,
       count(*) AS row_count,
       sum(amount) AS amount_sum,
       sum(octet_length(payload)) AS payload_bytes
FROM demo.lab.events_split
WHERE event_date = DATE '2024-06-15'
GROUP BY category
ORDER BY category;

-- The physical plan's IcebergScan lists the pushed filter. The date is
-- days since 1970-01-01: 19889 is 2024-06-15. The plan does not name the
-- files it skipped. The bounds query above is the file list.
EXPLAIN
SELECT category, count(*), sum(octet_length(payload))
FROM demo.lab.events_split
WHERE event_date = DATE '2024-06-15'
GROUP BY category;
