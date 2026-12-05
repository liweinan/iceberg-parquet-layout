#!/usr/bin/env python3
"""Write demo.lab.events_monolith as one Parquet file that a filter cannot skip.

The frame is built in GENERATION_PARTITIONS slices so the payload hash work
uses more than one core. coalesce(1) then hands Iceberg a single partition.
The table properties set the file-size and row-group ceilings above the whole
dataset, and write.distribution-mode=none tells Iceberg not to shuffle that
partition apart. The result is one data file and one row group.

Rows are not sorted. event_date is striped with `event_id % 180`, so the only
row group's min and max cover all 180 days. DuckDB, asked for one of those
days, still has to read that row group.
"""

from __future__ import annotations

import os

from pyspark.sql import functions as F

from common import (
    MONOLITH_PAGE_BYTES,
    MONOLITH_ROW_GROUP_BYTES,
    MONOLITH_TABLE,
    MONOLITH_TARGET_FILE_BYTES,
    PAYLOAD_BYTES,
    assert_monolith_layout,
    build_events,
    build_spark,
    count_on_date,
    create_events_table,
    data_size_mb,
    ensure_namespace,
    filter_date,
    filter_day_offset,
    list_data_files,
    monolith_table_properties,
    new_report,
    print_files,
    row_count_for,
    save_report,
    table_section,
    write_status,
)


def main() -> None:
    # Publish this before the session starts. DROP TABLE removes the metadata
    # file DuckDB may already be trying to open; the status file tells it to wait.
    write_status("monolith", "starting write_monolith.py")
    size_mb = data_size_mb()
    rows = row_count_for(size_mb)
    offset = filter_day_offset()
    day = filter_date(offset)
    print(
        f"[monolith] rows={rows} payload_bytes={PAYLOAD_BYTES} "
        f"target_mib={size_mb} filter_date={day.isoformat()}"
    )

    spark = None
    try:
        spark = build_spark("iceberg-parquet-layout-monolith")
        # One task for the write. A shuffle partition count of 1 is a backstop
        # in case distribution-mode=none is ignored and Iceberg shuffles anyway.
        spark.conf.set("spark.sql.shuffle.partitions", "1")
        ensure_namespace(spark)
        spark.sql(f"DROP TABLE IF EXISTS {MONOLITH_TABLE}")
        create_events_table(spark, MONOLITH_TABLE, monolith_table_properties())

        _assert_payload_length(spark, rows)

        # coalesce, not repartition: we want one output task, and we do not
        # want a sort. repartition(1) would also be one task, but it is a wide
        # shuffle; coalesce(1) pipelines the generation slices into that task.
        (
            build_events(spark, rows)
            .coalesce(1)
            .writeTo(MONOLITH_TABLE)
            .append()
        )

        files = list_data_files(spark, MONOLITH_TABLE)
        assert_monolith_layout(files)
        filter_rows = count_on_date(spark, MONOLITH_TABLE, day)
        if filter_rows <= 0:
            raise SystemExit(f"No rows on {day.isoformat()} in {MONOLITH_TABLE}")

        report = new_report(size_mb, rows, offset)
        report["spark_version"] = spark.version
        iceberg_version = os.environ.get("ICEBERG_VERSION")
        if iceberg_version:
            report["iceberg_version"] = iceberg_version
        report["monolith"] = table_section(
            spark,
            MONOLITH_TABLE,
            files,
            target_file_bytes=MONOLITH_TARGET_FILE_BYTES,
            row_group_size_bytes=MONOLITH_ROW_GROUP_BYTES,
            page_size_bytes=MONOLITH_PAGE_BYTES,
            filter_row_count=filter_rows,
        )
        # A previous split section would describe files this run just dropped.
        report.pop("split", None)
        path = save_report(report)
        print_files("[monolith] data files", files)
        print(f"[monolith] filter_date_row_count={filter_rows}")
        print(f"[monolith] metadata={report['monolith']['metadata_location']}")
        print(f"[monolith] wrote {path}")
        write_status(
            "monolith_done",
            "monolith is written; DuckDB waits until rewrite_split.py finishes",
        )
    except BaseException as exc:
        write_status("failed", f"write_monolith.py: {exc}")
        raise
    finally:
        if spark is not None:
            spark.stop()


def _assert_payload_length(spark, rows: int) -> None:
    """Catch a bad payload expression before writing a gigabyte of it."""
    sample_rows = min(rows, 32)
    lengths = (
        build_events(spark, sample_rows)
        .select(F.length(F.col("payload")).alias("payload_length"))
        .agg(F.min("payload_length").alias("low"), F.max("payload_length").alias("high"))
        .first()
    )
    if lengths["low"] != PAYLOAD_BYTES or lengths["high"] != PAYLOAD_BYTES:
        raise SystemExit(
            f"payload length is {lengths['low']}..{lengths['high']}, expected {PAYLOAD_BYTES}. "
            "The file would not land near DATA_SIZE_MB."
        )


if __name__ == "__main__":
    main()
