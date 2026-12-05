#!/usr/bin/env python3
"""Shared layout, schema, and Iceberg file inventory for the two Spark jobs.

The monolithic table and the 64MB table use one schema on purpose. DuckDB
compares them with one SQL statement, so a column that exists on only one
side would make that comparison meaningless.

event_date is the column that decides whether a file can be skipped. It is
`event_id % 180` days after 2024-01-01, and the write into the monolith does
not sort by it. Every Parquet row group therefore publishes a min/max that
covers the whole date range. The rewrite sorts and range-partitions on
event_date, so each small file publishes a narrow min/max.
"""

from __future__ import annotations

import json
import os
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

try:
    # Present in the Spark image. Absent when the self-check runs on the host.
    from pyspark.sql import Column, DataFrame, SparkSession
    from pyspark.sql import functions as F
except ImportError:
    Column = DataFrame = SparkSession = None
    F = None

# 180 distinct days, starting at this origin. Offset 166 is 2024-06-15.
DATE_ORIGIN = date(2024, 1, 1)
DATE_SPAN_DAYS = 180
DEFAULT_FILTER_DAY_OFFSET = 166

# 16 salted SHA-256 digests. Each digest is 32 raw bytes, so the column is
# 512 bytes and does not repeat itself. A repeated string would compress away
# and the "1 GiB file" would never show up on disk.
PAYLOAD_BYTES = 512
HASHES_PER_PAYLOAD = 16
CATEGORY_COUNT = 8

# Parquet's row-group size is a 32-bit int, so this cannot be 16GiB:
# Integer.parseInt rejects 17179869184. 2000MiB is under Integer.MAX_VALUE
# and above the default 1024MiB dataset, so coalesce(1) still yields one file
# and one row group. A much larger DATA_SIZE_MB rolls a second file; the
# monolith check allows that, as long as each file still spans every day.
MONOLITH_TARGET_FILE_BYTES = 2000 * 1024 * 1024
MONOLITH_ROW_GROUP_BYTES = 2000 * 1024 * 1024
# DuckDB decompresses one Parquet page at a time. A 32MiB page makes the
# monolith's buffer visibly larger than the 1MiB pages on the split table.
MONOLITH_PAGE_BYTES = 32 * 1024 * 1024

# Iceberg rolls a new data file when a writer crosses this size. Each range
# partition is sized at 90% of it so one task does not also emit a tiny tail.
SPLIT_TARGET_FILE_BYTES = 64 * 1024 * 1024
SPLIT_ROW_GROUP_BYTES = 64 * 1024 * 1024
SPLIT_PAGE_BYTES = 1 * 1024 * 1024
SPLIT_SLICE_NUMERATOR = 9
SPLIT_SLICE_DENOMINATOR = 10

# Below this, a 64MB target cannot produce more than a couple of files and
# the DuckDB comparison stops teaching anything.
MIN_MONOLITH_BYTES_FOR_SPLIT = 256 * 1024 * 1024
FILE_SIZE_MIN_BYTES = 32 * 1024 * 1024
FILE_SIZE_MAX_BYTES = 96 * 1024 * 1024

# Iceberg assigns these ids in column order on a new table. The decoder falls
# back to "any 4-byte value that is a date in 2024" if a future Iceberg
# version numbers them differently.
FIELD_IDS = {
    1: "event_id",
    2: "event_date",
    3: "category",
    4: "amount",
    5: "payload",
}

NAMESPACE = "demo.lab"
MONOLITH_TABLE = "demo.lab.events_monolith"
SPLIT_TABLE = "demo.lab.events_split"
DEFAULT_REPORT_PATH = "/out/layout_report.json"
DEFAULT_STATUS_PATH = "/out/spark_status.json"

UNIX_EPOCH = date(1970, 1, 1)


def data_size_mb() -> int:
    """MiB of payload the monolith should contain, before Parquet overhead."""
    raw = os.environ.get("DATA_SIZE_MB", "1024")
    try:
        value = int(raw)
    except ValueError as exc:
        raise SystemExit(f"DATA_SIZE_MB must be an integer, got {raw!r}") from exc
    if value < 1:
        raise SystemExit("DATA_SIZE_MB must be >= 1")
    return value


def filter_day_offset() -> int:
    raw = os.environ.get("FILTER_DAY_OFFSET", str(DEFAULT_FILTER_DAY_OFFSET))
    try:
        value = int(raw)
    except ValueError as exc:
        raise SystemExit(f"FILTER_DAY_OFFSET must be an integer, got {raw!r}") from exc
    if not 0 <= value < DATE_SPAN_DAYS:
        raise SystemExit(
            f"FILTER_DAY_OFFSET must be in 0..{DATE_SPAN_DAYS - 1}, got {value}"
        )
    return value


def filter_date(offset: int | None = None) -> date:
    return DATE_ORIGIN + timedelta(days=DEFAULT_FILTER_DAY_OFFSET if offset is None else offset)


def row_count_for(size_mb: int) -> int:
    """How many rows it takes for `size_mb` MiB of payload, ignoring other columns."""
    return size_mb * 1024 * 1024 // PAYLOAD_BYTES


def split_slice_bytes() -> int:
    """Target bytes per range partition: 90% of the Iceberg file-size ceiling."""
    return SPLIT_TARGET_FILE_BYTES * SPLIT_SLICE_NUMERATOR // SPLIT_SLICE_DENOMINATOR


def report_path_from_env() -> Path:
    return Path(os.environ.get("LAYOUT_REPORT", DEFAULT_REPORT_PATH))


def build_spark(app_name: str) -> SparkSession:
    """Start a session that already has the catalog from spark-defaults.conf.

    spark-submit reads that file before this process exists, so driver memory
    and the MinIO endpoint are already in effect. Building the session here
    does not re-apply spark.driver.memory.
    """
    if SparkSession is None or F is None:
        raise SystemExit("pyspark is not installed. Run this job with spark-submit in the Spark image.")
    spark = SparkSession.builder.appName(app_name).getOrCreate()
    spark.sparkContext.setLogLevel(os.environ.get("SPARK_LOG_LEVEL", "WARN"))
    return spark


def payload_column(event_id: Column) -> Column:
    """512 bytes that Snappy cannot shrink.

    sha2(..., 256) is a hex string. unhex turns it into 32 raw bytes. Each
    salt changes the digest, so the 512 bytes are not a repeated block.
    Repeating one digest would compress by roughly 16x and the file-size
    lesson would disappear.
    """
    digests = [
        F.unhex(F.sha2(F.concat(event_id.cast("string"), F.lit(f":{salt}")), 256))
        for salt in range(HASHES_PER_PAYLOAD)
    ]
    return F.concat(*digests)


def build_events(spark: SparkSession, rows: int) -> DataFrame:
    """Lazy event frame. Nothing is written until an action runs.

    Dates are striped through the id (`id % 180`), not clustered. A later
    coalesce(1) therefore writes a file whose event_date statistics cover
    every day. Category uses integer division of the id so it is not a
    function of the date: each day contains all 8 categories.

    Spark's `/` on longs is floating division. floor() is what makes
    `category = (id / 180) % 8` an integer bucket.
    """
    partitions = int(os.environ.get("GENERATION_PARTITIONS", "8"))
    if partitions < 1:
        raise SystemExit("GENERATION_PARTITIONS must be >= 1")
    event_id = F.col("id")
    day_offset = (event_id % F.lit(DATE_SPAN_DAYS)).cast("int")
    category = (F.floor(event_id / F.lit(DATE_SPAN_DAYS)) % F.lit(CATEGORY_COUNT)).cast("int")
    return (
        spark.range(0, rows, 1, partitions)
        .select(
            event_id.alias("event_id"),
            F.date_add(F.to_date(F.lit(DATE_ORIGIN.isoformat())), day_offset).alias("event_date"),
            category.alias("category"),
            (event_id % F.lit(10000)).cast("double").alias("amount"),
            payload_column(event_id).alias("payload"),
        )
    )


def create_events_table(spark: SparkSession, table: str, properties: dict[str, str]) -> None:
    """Create an unpartitioned Iceberg table. Skipping files is the statistics' job.

    A PARTITIONED BY (event_date) table would also skip files, but it would
    hide the lesson this lab is about: Parquet and Iceberg min/max bounds on
    an otherwise ordinary file. The split table stays unpartitioned on purpose.
    """
    property_sql = ",\n            ".join(
        f"'{key}' = '{value}'" for key, value in properties.items()
    )
    spark.sql(
        f"""
        CREATE TABLE {table} (
            event_id   BIGINT COMMENT 'Row id. Also the seed for the payload bytes.',
            event_date DATE   COMMENT 'Filter and sort key, striped by event_id modulo 180.',
            category   INT    COMMENT 'Group key for the demo aggregate. Independent of event_date.',
            amount     DOUBLE COMMENT 'Whole number. Sums stay exact below 2^53 and do not depend on row order.',
            payload    BINARY COMMENT '512 incompressible bytes. Touched by the query so the scan moves real data.'
        )
        USING iceberg
        TBLPROPERTIES (
            {property_sql}
        )
        """
    )


def monolith_table_properties() -> dict[str, str]:
    return {
        "write.target-file-size-bytes": str(MONOLITH_TARGET_FILE_BYTES),
        "write.parquet.row-group-size-bytes": str(MONOLITH_ROW_GROUP_BYTES),
        # Page size is the decompression buffer, not the skip boundary.
        "write.parquet.page-size-bytes": str(MONOLITH_PAGE_BYTES),
        # none: do not reshuffle the single coalesced partition into more tasks.
        "write.distribution-mode": "none",
        "write.parquet.compression-codec": "snappy",
        # Min/max of random bytes is useless and bloats the manifest.
        "write.metadata.metrics.column.payload": "none",
        "write.spark.fanout.enabled": "false",
    }


def split_table_properties() -> dict[str, str]:
    return {
        "write.target-file-size-bytes": str(SPLIT_TARGET_FILE_BYTES),
        "write.parquet.row-group-size-bytes": str(SPLIT_ROW_GROUP_BYTES),
        "write.parquet.page-size-bytes": str(SPLIT_PAGE_BYTES),
        # range: shuffle by the table sort order (set with WRITE ORDERED BY)
        # into spark.sql.shuffle.partitions tasks. Each task then writes locally
        # sorted rows and rolls a file at write.target-file-size-bytes.
        "write.distribution-mode": "range",
        "write.parquet.compression-codec": "snappy",
        "write.metadata.metrics.column.payload": "none",
        "write.spark.fanout.enabled": "false",
    }


def ensure_namespace(spark: SparkSession) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}")


def count_on_date(spark: SparkSession, table: str, day: date) -> int:
    """Count one day. Spark reads event_date only; payload is not in the plan."""
    row = spark.sql(
        f"""
        SELECT count(*) AS rows
        FROM {table}
        WHERE event_date = DATE '{day.isoformat()}'
        """
    ).first()
    return int(row["rows"])


def metadata_location(spark: SparkSession, table: str) -> str:
    """Current metadata.json. DuckDB scans the directory and pins this version."""
    row = spark.sql(
        f"""
        SELECT file
        FROM {table}.metadata_log_entries
        ORDER BY timestamp DESC, latest_sequence_number DESC
        LIMIT 1
        """
    ).first()
    if row is None or not row["file"]:
        raise SystemExit(f"{table} has no Iceberg metadata log entry")
    location = str(row["file"])
    if location.startswith("s3a://"):
        location = "s3://" + location[len("s3a://") :]
    return location


def list_data_files(spark: SparkSession, table: str) -> list[dict]:
    """Current snapshot's data files, with event_date bounds decoded.

    `.files` is an Iceberg metadata table. `content = 0` keeps data files and
    drops delete files. This lab never writes deletes.
    """
    rows = spark.sql(
        f"""
        SELECT file_path, file_size_in_bytes, record_count, lower_bounds, upper_bounds
        FROM {table}.files
        WHERE content = 0
        """
    ).collect()
    files: list[dict] = []
    for row in rows:
        lower_date, lower_decoded = extract_event_date(row["lower_bounds"])
        upper_date, upper_decoded = extract_event_date(row["upper_bounds"])
        lower_hex = hex_map(row["lower_bounds"])
        upper_hex = hex_map(row["upper_bounds"])
        if lower_date is None or upper_date is None:
            raise SystemExit(
                "Iceberg published no event_date min/max for "
                f"{row['file_path']}. lower={lower_hex} upper={upper_hex}. "
                "File skipping cannot work without those bounds."
            )
        lower = date.fromisoformat(lower_date)
        upper = date.fromisoformat(upper_date)
        files.append(
            {
                "path": str(row["file_path"]),
                "size_bytes": int(row["file_size_in_bytes"]),
                "record_count": int(row["record_count"]),
                "event_date_lower": lower_date,
                "event_date_upper": upper_date,
                "event_date_span_days": (upper - lower).days,
                "lower_bounds": lower_decoded,
                "upper_bounds": upper_decoded,
                "lower_bounds_hex": lower_hex,
                "upper_bounds_hex": upper_hex,
            }
        )
    files.sort(key=lambda item: (item["event_date_lower"], item["path"]))
    if not files:
        raise SystemExit(f"{table} has no data files")
    return files


def table_section(
    spark: SparkSession,
    table: str,
    files: list[dict],
    *,
    target_file_bytes: int,
    row_group_size_bytes: int,
    page_size_bytes: int,
    filter_row_count: int,
) -> dict:
    return {
        "table": table,
        "metadata_location": metadata_location(spark, table),
        "target_file_bytes": target_file_bytes,
        "row_group_size_bytes": row_group_size_bytes,
        "page_size_bytes": page_size_bytes,
        "filter_date_row_count": filter_row_count,
        "file_count": len(files),
        "total_bytes": sum(int(item["size_bytes"]) for item in files),
        "total_records": sum(int(item["record_count"]) for item in files),
        "files": files,
    }


def new_report(size_mb: int, rows: int, offset: int) -> dict:
    day = filter_date(offset)
    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "data_size_mb": size_mb,
        "row_count": rows,
        "payload_bytes": PAYLOAD_BYTES,
        "category_count": CATEGORY_COUNT,
        "date_origin": DATE_ORIGIN.isoformat(),
        "date_span_days": DATE_SPAN_DAYS,
        "filter_day_offset": offset,
        "filter_date": day.isoformat(),
        "split_target_file_bytes": SPLIT_TARGET_FILE_BYTES,
        "split_slice_bytes": split_slice_bytes(),
        "notes": {
            "row_group_size_bytes": (
                "Configured Parquet row-group flush boundary. DuckDB prints the "
                "measured row-group size from the file footer."
            ),
            "page_size_bytes": (
                "Configured Parquet page size. A reader decompresses a page into "
                "a buffer; it does not allocate the whole row group up front."
            ),
            "split_slice_bytes": (
                "Bytes aimed at each range partition. It sits under "
                "split_target_file_bytes so a task writes one file instead of "
                "a full file plus a tiny remainder."
            ),
        },
    }


def load_report(path: Path | None = None) -> dict:
    report_path = path or report_path_from_env()
    if not report_path.exists():
        raise SystemExit(
            f"Layout report not found at {report_path}. Run write_monolith.py first."
        )
    return json.loads(report_path.read_text(encoding="utf-8"))


def save_report(report: dict, path: Path | None = None) -> Path:
    report_path = path or report_path_from_env()
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    return report_path


def status_path_from_env() -> Path:
    return Path(os.environ.get("SPARK_STATUS", DEFAULT_STATUS_PATH))


def write_status(phase: str, detail: str) -> None:
    """Publish what the Spark container is doing so DuckDB can wait.

    phase is one of: monolith, monolith_done, split, ready, failed.
    DuckDB treats the first three as "a write is in progress" and does not
    open metadata that this process is about to drop. The file is replaced
    atomically so a reader never sees a half-written document.
    """
    path = status_path_from_env()
    payload = {
        "phase": phase,
        "detail": detail,
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_suffix(".json.tmp")
        temporary.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
        temporary.replace(path)
    except OSError as exc:
        print(f"[status] could not write {path}: {exc}")
    else:
        print(f"[status] phase={phase} {detail}")


def assert_monolith_layout(files: list[dict]) -> None:
    """The bad layout: one or two files, and each one covers every day."""
    if len(files) not in (1, 2):
        sizes = [int(item["size_bytes"]) for item in files]
        raise SystemExit(
            f"Monolith wrote {len(files)} data files, expected 1 or 2. sizes={sizes}. "
            "coalesce(1) plus a target file size above the dataset should prevent this."
        )
    required_span = DATE_SPAN_DAYS - 1
    for item in files:
        span = int(item["event_date_span_days"])
        if span < required_span:
            raise SystemExit(
                "Monolith file does not cover the full date range "
                f"({item['event_date_lower']}..{item['event_date_upper']}, span={span}). "
                "A filter on one day would be able to skip it, which is the split layout's job."
            )


def assert_split_layout(files: list[dict], monolith_files: list[dict], day: date) -> None:
    """The good layout: ~64MB files, each covering a short date slice."""
    if len(files) < 2:
        raise SystemExit(
            "Split layout produced a single data file. Raise DATA_SIZE_MB so the "
            "64MB target can cut the table into more than one file."
        )
    monolith_records = sum(int(item["record_count"]) for item in monolith_files)
    split_records = sum(int(item["record_count"]) for item in files)
    if monolith_records != split_records:
        raise SystemExit(
            f"Rewrite dropped or duplicated rows: monolith={monolith_records} split={split_records}"
        )

    sizes = sorted(int(item["size_bytes"]) for item in files)
    # sizes[0] is the short-tail exemption. A huge smallest file is still caught
    # by too_large, because that check looks at every file.
    body = sizes[1:]
    too_large = [size for size in sizes if size > FILE_SIZE_MAX_BYTES]
    too_small = [size for size in body if size < FILE_SIZE_MIN_BYTES]
    if too_large or too_small:
        raise SystemExit(
            "Split files are not near 64MiB. One short tail may be smaller than "
            f"{FILE_SIZE_MIN_BYTES} bytes; every other file must sit between "
            f"{FILE_SIZE_MIN_BYTES} and {FILE_SIZE_MAX_BYTES}. sizes={sizes}"
        )

    monolith_span = max(int(item["event_date_span_days"]) for item in monolith_files)
    wide = [
        item["path"]
        for item in files
        if int(item["event_date_span_days"]) > monolith_span // 2
    ]
    if wide:
        raise SystemExit(
            "Some split files still cover more than half of the date domain. "
            f"Range distribution did not cluster event_date. paths={wide}"
        )

    matching = [item for item in files if _covers_day(item, day)]
    if not matching:
        raise SystemExit(
            f"No split file covers {day.isoformat()}. Bounds are wrong or the day was dropped."
        )
    allowed = max(2, len(files) // 4)
    if len(matching) > allowed:
        raise SystemExit(
            f"{len(matching)} of {len(files)} split files cover {day.isoformat()}. "
            f"Expected at most {allowed}. Date ranges are still too wide to skip files."
        )


def print_files(title: str, files: list[dict]) -> None:
    print(title)
    print(f"{'bytes':>12}  {'records':>10}  {'span_days':>9}  event_date")
    for item in files:
        print(
            f"{item['size_bytes']:12d}  {item['record_count']:10d}  "
            f"{item['event_date_span_days']:9d}  "
            f"{item['event_date_lower']} .. {item['event_date_upper']}"
        )
        print(f"             {item['path']}")


def _covers_day(item: dict, day: date) -> bool:
    lower = date.fromisoformat(item["event_date_lower"])
    upper = date.fromisoformat(item["event_date_upper"])
    return lower <= day <= upper


def extract_event_date(raw_map: object) -> tuple[str | None, dict]:
    """Decode Iceberg lower_bounds / upper_bounds into JSON-friendly values."""
    decoded: dict[str, object] = {}
    fallback: list[tuple[int, str]] = []
    for key, value in _as_map(raw_map).items():
        field_id = int(key)
        name = FIELD_IDS.get(field_id, f"field_{field_id}")
        raw = _as_bytes(value)
        decoded[name] = _decode_bound(name, raw)
        if len(raw) >= 4:
            found = _decode_date(raw[:4])
            if found is not None and found.year == 2024:
                fallback.append((field_id, found.isoformat()))
    event_date = decoded.get("event_date")
    if isinstance(event_date, str) and event_date.startswith("2024-"):
        return event_date, decoded
    if len(fallback) == 1:
        field_id, iso = fallback[0]
        decoded["event_date"] = iso
        decoded["event_date_decoded_from_field_id"] = field_id
        return iso, decoded
    return None, decoded


def hex_map(raw_map: object) -> dict[str, str]:
    rendered: dict[str, str] = {}
    for key, value in _as_map(raw_map).items():
        raw = _as_bytes(value)
        if len(raw) > 16:
            rendered[str(int(key))] = f"<{len(raw)} bytes>"
        else:
            rendered[str(int(key))] = raw.hex()
    return rendered


def _decode_bound(name: str, raw: bytes) -> object:
    if name == "event_date" and len(raw) >= 4:
        found = _decode_date(raw[:4])
        return found.isoformat() if found is not None else raw[:4].hex()
    if name == "event_id" and len(raw) >= 8:
        return int.from_bytes(raw[:8], "little", signed=True)
    if name == "category" and len(raw) >= 4:
        return int.from_bytes(raw[:4], "little", signed=True)
    if name == "amount" and len(raw) >= 8:
        import struct

        return struct.unpack("<d", raw[:8])[0]
    if name == "payload":
        return f"<{len(raw)} bytes>"
    return raw.hex()


def _decode_date(raw: bytes) -> date | None:
    # Iceberg stores a DATE as a 4-byte little-endian day count from 1970-01-01.
    days = int.from_bytes(raw[:4], "little", signed=True)
    try:
        return UNIX_EPOCH + timedelta(days=days)
    except OverflowError:
        return None


def _as_map(value: object) -> dict:
    if value is None:
        return {}
    if isinstance(value, dict):
        return value
    return dict(value)


def _as_bytes(value: object) -> bytes:
    if value is None:
        return b""
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value)
    if isinstance(value, list) and value and isinstance(value[0], int):
        return bytes((item & 0xFF) for item in value)
    return bytes(value)


def _self_check() -> None:
    """Host-side checks that do not need Spark or Docker."""
    if filter_date(DEFAULT_FILTER_DAY_OFFSET) != date(2024, 6, 15):
        raise SystemExit("offset 166 is no longer 2024-06-15; update the docs")
    if HASHES_PER_PAYLOAD * 32 != PAYLOAD_BYTES:
        raise SystemExit("payload hash count does not add up to PAYLOAD_BYTES")
    if row_count_for(1024) != 1024 * 1024 * 1024 // PAYLOAD_BYTES:
        raise SystemExit("row_count_for drifted")
    raw = (date(2024, 6, 15) - UNIX_EPOCH).days.to_bytes(4, "little", signed=True)
    decoded, _details = extract_event_date({2: raw})
    if decoded != "2024-06-15":
        raise SystemExit(f"event_date decoder returned {decoded}")
    import tempfile

    with tempfile.TemporaryDirectory() as directory:
        os.environ["SPARK_STATUS"] = str(Path(directory) / "spark_status.json")
        write_status("ready", "self-check")
        loaded = json.loads(Path(os.environ["SPARK_STATUS"]).read_text(encoding="utf-8"))
        if loaded["phase"] != "ready" or loaded["detail"] != "self-check":
            raise SystemExit(f"write_status round-trip failed: {loaded}")
        os.environ.pop("SPARK_STATUS", None)
    print("common.py self-check ok")


if __name__ == "__main__":
    _self_check()
