#!/usr/bin/env python3
"""Rewrite the monolith as ~64MB files whose event_date bounds are narrow.

Cutting a file into 64MB pieces does not, by itself, let DuckDB skip any of
them. If each piece still contains every day, every piece's min/max matches
the filter and every piece is read. This job therefore does two things:

1. ALTER TABLE ... WRITE ORDERED BY event_date, and set
   write.distribution-mode=range. Iceberg range-shuffles into
   spark.sql.shuffle.partitions tasks and locally sorts each task.
2. Set write.target-file-size-bytes to 64MiB. The partition count is chosen
   so each task receives about 90% of that ceiling and writes one file.

A task that received a mixed hash of dates would still write a 64MB file
with wide bounds. The sort is the part that makes pushdown work.
"""

from __future__ import annotations

import math
from datetime import date

from common import (
    MIN_MONOLITH_BYTES_FOR_SPLIT,
    MONOLITH_TABLE,
    SPLIT_PAGE_BYTES,
    SPLIT_ROW_GROUP_BYTES,
    SPLIT_TABLE,
    SPLIT_TARGET_FILE_BYTES,
    assert_split_layout,
    build_spark,
    count_on_date,
    create_events_table,
    ensure_namespace,
    list_data_files,
    load_report,
    print_files,
    save_report,
    split_slice_bytes,
    split_table_properties,
    table_section,
    write_status,
)


def main() -> None:
    write_status("split", "starting rewrite_split.py")
    spark = None
    try:
        report = load_report()
        if "monolith" not in report:
            raise SystemExit("layout report has no monolith section. Run write_monolith.py first.")
        day = date.fromisoformat(report["filter_date"])

        spark = build_spark("iceberg-parquet-layout-split")
        ensure_namespace(spark)
        monolith_files = list_data_files(spark, MONOLITH_TABLE)
        total_bytes = sum(int(item["size_bytes"]) for item in monolith_files)
        if total_bytes < MIN_MONOLITH_BYTES_FOR_SPLIT:
            raise SystemExit(
                f"Monolith is only {total_bytes} bytes. Set DATA_SIZE_MB to at least "
                f"{MIN_MONOLITH_BYTES_FOR_SPLIT // (1024 * 1024)} so the rewrite can "
                "roll files near 64MiB."
            )

        slice_bytes = split_slice_bytes()
        # ceil, so we round toward more tasks and slightly smaller files rather
        # than one task that crosses the 64MB roll point and emits a tiny extra file.
        partitions = max(2, math.ceil(total_bytes / slice_bytes))
        # AQE is already off in spark-defaults.conf. Set the partition count here,
        # next to the arithmetic, because this is the knob that picks file size.
        # Iceberg's range distribution uses spark.sql.shuffle.partitions as the
        # number of sort ranges. It does not invent that number from the 64MB target.
        spark.conf.set("spark.sql.adaptive.enabled", "false")
        spark.conf.set("spark.sql.shuffle.partitions", str(partitions))
        print(
            f"[split] monolith_bytes={total_bytes} partitions={partitions} "
            f"slice_bytes={slice_bytes} roll_bytes={SPLIT_TARGET_FILE_BYTES} "
            f"filter_date={day.isoformat()}"
        )

        spark.sql(f"DROP TABLE IF EXISTS {SPLIT_TABLE}")
        create_events_table(spark, SPLIT_TABLE, split_table_properties())
        # Sort order must exist before the insert. Range distribution has
        # nothing to range on until WRITE ORDERED BY has been committed.
        spark.sql(f"ALTER TABLE {SPLIT_TABLE} WRITE ORDERED BY event_date")
        spark.table(MONOLITH_TABLE).writeTo(SPLIT_TABLE).append()

        files = list_data_files(spark, SPLIT_TABLE)
        assert_split_layout(files, monolith_files, day)
        filter_rows = count_on_date(spark, SPLIT_TABLE, day)
        monolith_filter_rows = int(report["monolith"]["filter_date_row_count"])
        if filter_rows != monolith_filter_rows:
            raise SystemExit(
                "Filter-day row count changed during the rewrite: "
                f"monolith={monolith_filter_rows} split={filter_rows}"
            )

        report["split"] = table_section(
            spark,
            SPLIT_TABLE,
            files,
            target_file_bytes=SPLIT_TARGET_FILE_BYTES,
            row_group_size_bytes=SPLIT_ROW_GROUP_BYTES,
            page_size_bytes=SPLIT_PAGE_BYTES,
            filter_row_count=filter_rows,
        )
        path = save_report(report)
        print_files("[split] data files", files)
        matching = [
            item["path"]
            for item in files
            if item["event_date_lower"] <= day.isoformat() <= item["event_date_upper"]
        ]
        print(f"[split] files_covering_{day.isoformat()}={len(matching)} of {len(files)}")
        for path_text in matching:
            print(f"[split]   {path_text}")
        print(f"[split] metadata={report['split']['metadata_location']}")
        print(f"[split] wrote {path}")
        write_status("ready", "monolith and split are ready for DuckDB")
    except BaseException as exc:
        write_status("failed", f"rewrite_split.py: {exc}")
        raise
    finally:
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    main()
