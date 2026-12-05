#!/usr/bin/env python3
"""Compare one filtered aggregate on the monolithic and the 64MB Iceberg tables.

Both runs use a fresh DuckDB connection. The monolith scan must not leave its
buffer pool behind and make the split scan look hungrier than it is.

The query touches `payload` on purpose. DuckDB's projection pushdown would
otherwise skip that column, and a 1GiB file of unread bytes would not show up
in "bytes read" at all. `sum(octet_length(payload))` is enough to force the
column to be decompressed; `count(*) * 512` would not read it.

What is asserted:
- both layouts return the same aggregates
- the split scan's reported bytes are under half of the monolith scan's bytes
- when the profiler reports a file count, the split scan opens fewer files
  than the split table contains

Memory is printed and stored. It is not asserted. DuckDB streams Parquet a
page at a time, so peak RAM is not the size of the object. A large page size
and a larger buffer pool after the monolith scan are the memory signal.
"""

from __future__ import annotations

import json
import os
import re
import time
from pathlib import Path

import duckdb

BYTE_LABELS = ("Total Bytes Read", "Bytes Read")
FILES_READ_LABELS = ("Total Files Read", "Files Read")
FILES_SKIPPED_LABELS = ("Total Files Skipped", "Files Skipped")

# One scan operator reports the total. Taking the max ignores the same number
# repeated by a parent node in the JSON profile.
METRIC_PATTERN = r"{label}\s*[:=]\s*\"?([0-9][0-9,]*)"
# Spark publishes these while it is dropping or rewriting metadata.
SPARK_BUSY_PHASES = {"monolith", "monolith_done", "split"}
STATUS_POLL_SECONDS = 5


def main() -> None:
    report_path = Path(os.environ.get("LAYOUT_REPORT", "/out/layout_report.json"))
    result_path = Path(os.environ.get("COMPARE_RESULT", "/out/compare_result.json"))
    report = _wait_for_report(report_path)

    filter_day = report["filter_date"]
    print(f"[compare] duckdb {duckdb.__version__}")
    print(f"[compare] filter_date={filter_day}")
    print("[compare] each layout uses its own connection so buffer pools are not shared")

    monolith = measure("monolith", report["monolith"], filter_day)
    split = measure("split", report["split"], filter_day)
    _print_report(monolith, split)

    result = {
        "duckdb_version": duckdb.__version__,
        "filter_date": filter_day,
        "monolith": _public_measurement(monolith),
        "split": _public_measurement(split),
        "passed": False,
    }
    result_path.parent.mkdir(parents=True, exist_ok=True)
    result_path.write_text(json.dumps(_json_ready(result), indent=2) + "\n", encoding="utf-8")
    _write_learning_report(report, result)

    if not _same_aggregates(monolith["rows"], split["rows"]):
        raise SystemExit(
            "Aggregates differ.\n"
            f"monolith={monolith['rows']}\n"
            f"split={split['rows']}"
        )
    if monolith["bytes_read"] is None or split["bytes_read"] is None:
        raise SystemExit(
            "EXPLAIN ANALYZE did not report bytes read. "
            "Full plans: /out/explain_monolith.txt and /out/explain_split.txt"
        )
    if split["bytes_read"] * 2 >= monolith["bytes_read"]:
        raise SystemExit(
            "The split layout did not read significantly fewer bytes "
            f"(monolith={monolith['bytes_read']} split={split['bytes_read']}). "
            "File min/max statistics are probably still wide, so DuckDB could not skip files."
        )
    # Prefer "files skipped": a scan can also open manifests, so "files read"
    # is not always comparable to the data-file count. Either signal is enough
    # to show that some data files were rejected. Bytes read is the hard check.
    split_file_count = int(report["split"]["file_count"])
    if split["files_skipped"] is not None:
        if split["files_skipped"] <= 0:
            raise SystemExit(
                f"DuckDB skipped no split files (files_read={split['files_read']}, "
                f"files_on_disk={split_file_count}). Predicate pushdown did not reject any file."
            )
    elif split["files_read"] is not None and split["files_read"] >= split_file_count:
        raise SystemExit(
            f"DuckDB opened {split['files_read']} of {split_file_count} split files. "
            "Predicate pushdown did not skip any."
        )

    result["passed"] = True
    result_path.write_text(json.dumps(_json_ready(result), indent=2) + "\n", encoding="utf-8")
    _write_learning_report(report, result)
    print("[compare] passed")
    print(f"[compare] wrote {result_path}")
    print(
        "[compare] Bytes read and the peak buffer follow the files whose "
        "event_date min/max contain the filter day. The monolith row group "
        "covers every day, so that scan decompresses it. The split scan opens "
        "only the matching file. DuckDB still decompresses a page at a time; "
        "the monolith pages are 32MiB and the split pages are 1MiB."
    )


def _write_learning_report(layout: dict, result: dict) -> None:
    """Refresh out/REPORT.md. A writer failure must not hide a failed comparison."""
    try:
        from write_report import write_learning_report

        path = write_learning_report(layout, result)
    except Exception as exc:
        print(f"[compare] learning report was not written: {exc}")
        return
    print(f"[compare] learning report {path}")


def measure(name: str, section: dict, filter_day: str) -> dict:
    table_root, version = scan_target(section["metadata_location"])
    sql = filtered_aggregate_sql(table_root, version, filter_day)
    print(f"[compare] {name} metadata={section['metadata_location']}")
    print(f"[compare] {name} sql:\n{sql}")

    connection = connect()
    before = memory_snapshot(connection)
    profile_path = Path(f"/out/profile_{name}.json")
    # Profiling and EXPLAIN ANALYZE observe the same execution. The aggregate
    # rows are fetched afterwards, so the byte counts below are not doubled.
    # A DuckDB build that rejects the profiling pragmas still has EXPLAIN ANALYZE.
    try:
        connection.execute("PRAGMA enable_profiling='json'")
        connection.execute(f"PRAGMA profiling_output='{_sql_quote(str(profile_path))}'")
    except duckdb.Error as exc:
        print(f"[compare] {name} profiling not enabled: {exc}")
    explain_text = _explain_analyze(connection, sql)
    # Read the profile before the next statement. duckdb_memory() would
    # overwrite profiling_output with a profile of itself.
    profile_text = profile_path.read_text(encoding="utf-8") if profile_path.exists() else ""
    _disable_profiling(connection)
    after = memory_snapshot(connection)

    cursor = connection.execute(sql)
    rows = _normalize_rows(cursor.fetchall())
    if not rows:
        raise SystemExit(f"{name} returned no rows for {filter_day}. The filter day is missing.")

    explain_path = Path(f"/out/explain_{name}.txt")
    explain_path.write_text(explain_text + "\n", encoding="utf-8")
    row_groups = fetch_row_groups(connection, [item["path"] for item in section["files"]])
    connection.close()
    scan = _scan_metrics(explain_text, profile_text)

    return {
        "name": name,
        "sql": sql,
        "metadata_location": section["metadata_location"],
        "file_count": int(section["file_count"]),
        "total_bytes": int(section["total_bytes"]),
        "rows": rows,
        "bytes_read": scan["bytes_read"],
        "files_read": scan["files_read"],
        "files_skipped": scan["files_skipped"],
        "peak_buffer_bytes": scan["peak_buffer_bytes"],
        "memory_before": before,
        "memory_after": after,
        "row_groups": row_groups,
        "explain_path": str(explain_path),
    }


def connect() -> duckdb.DuckDBPyConnection:
    """New process-local database with httpfs, iceberg, and the MinIO secret.

    INSTALL is satisfied from the extension cache built into the image.
    Runtime proxy variables are empty, so this must not need to download.
    """
    connection = duckdb.connect()
    # Not a connect() config key in DuckDB 1.5. A missing progress bar is
    # cosmetic; a rejected setting would hide the real scan error.
    try:
        connection.execute("SET enable_progress_bar=false")
    except duckdb.Error:
        pass
    connection.execute("SET TimeZone='UTC'")
    # Same thread count on both layouts. Threads change speed, not which
    # files match the filter. 4 leaves headroom next to the 4GB memory cap.
    connection.execute("SET threads=4")
    connection.execute("SET memory_limit='4GB'")
    for extension in ("httpfs", "iceberg"):
        connection.execute(f"INSTALL {extension}")
        connection.execute(f"LOAD {extension}")
    endpoint = os.environ.get("S3_ENDPOINT", "minio:9000")
    access_key = os.environ.get("S3_ACCESS_KEY", "admin")
    secret_key = os.environ.get("S3_SECRET_KEY", "password")
    region = os.environ.get("S3_REGION", "us-east-1")
    connection.execute(
        f"""
        CREATE OR REPLACE SECRET minio (
            TYPE S3,
            KEY_ID '{_sql_quote(access_key)}',
            SECRET '{_sql_quote(secret_key)}',
            REGION '{_sql_quote(region)}',
            ENDPOINT '{_sql_quote(endpoint)}',
            URL_STYLE 'path',
            USE_SSL false
        )
        """
    )
    return connection


def filtered_aggregate_sql(table_root: str, version: str, filter_day: str) -> str:
    """The scan both layouts run.

    iceberg_scan is pointed at the table directory, and `version` pins the
    metadata file stem (`v1` from `v1.metadata.json`). Passing the metadata
    file path itself makes DuckDB treat that file as a directory.

    allow_moved_paths lets the reader open s3:// objects when the metadata
    was written by Spark's S3FileIO on the same bucket.
    """
    return f"""
SELECT category,
       count(*) AS row_count,
       sum(amount) AS amount_sum,
       sum(octet_length(payload)) AS payload_bytes
FROM iceberg_scan(
    '{_sql_quote(table_root)}',
    version = '{_sql_quote(version)}',
    allow_moved_paths = true
)
WHERE event_date = DATE '{_sql_quote(filter_day)}'
GROUP BY category
ORDER BY category
""".strip()


def scan_target(metadata_location: str) -> tuple[str, str]:
    """Split s3://.../metadata/v3.metadata.json into (table root, 'v3')."""
    marker = "/metadata/"
    index = metadata_location.rfind(marker)
    if index < 0:
        raise SystemExit(f"Not an Iceberg metadata path: {metadata_location}")
    table_root = metadata_location[:index]
    file_name = metadata_location[index + len(marker) :]
    version = file_name.replace(".metadata.json.gz", "").replace(".metadata.json", "")
    if not version or version == file_name:
        raise SystemExit(f"Cannot parse an Iceberg metadata version from {metadata_location}")
    return table_root, version


def fetch_row_groups(connection: duckdb.DuckDBPyConnection, paths: list[str]) -> list[dict]:
    """Read Parquet footers only. This shows the row group the query had to accept or skip.

    `path_in_schema` is a VARCHAR in some DuckDB builds and a one-element list
    in others. Try the scalar form, then the list form.
    """
    if not paths:
        return []
    file_list = "[" + ", ".join("'" + _sql_quote(path) + "'" for path in paths) + "]"
    errors: list[str] = []
    for path_expr in ("path_in_schema", "path_in_schema[1]"):
        sql = f"""
            SELECT file_name,
                   row_group_id,
                   any_value(row_group_num_rows) AS rows_in_group,
                   sum(total_compressed_size) AS compressed_bytes,
                   min(CASE WHEN {path_expr} = 'event_date' THEN stats_min END) AS event_date_min,
                   max(CASE WHEN {path_expr} = 'event_date' THEN stats_max END) AS event_date_max
            FROM parquet_metadata({file_list})
            GROUP BY file_name, row_group_id
            ORDER BY file_name, row_group_id
        """
        try:
            cursor = connection.execute(sql)
            columns = [item[0] for item in cursor.description]
            return [dict(zip(columns, row)) for row in cursor.fetchall()]
        except duckdb.Error as exc:
            errors.append(f"{path_expr}: {exc}")
    print("[compare] parquet footer summary was not available:")
    for message in errors:
        print(f"[compare]   {message}")
    return []


def memory_snapshot(connection: duckdb.DuckDBPyConnection) -> dict:
    cursor = connection.execute("SELECT * FROM duckdb_memory()")
    columns = [item[0] for item in cursor.description]
    records = [dict(zip(columns, row)) for row in cursor.fetchall()]
    usage_column = _column(columns, "memory_usage_bytes")
    temp_column = _column(columns, "temporary_storage_bytes")
    total = sum(int(record.get(usage_column) or 0) for record in records) if usage_column else 0
    temporary = sum(int(record.get(temp_column) or 0) for record in records) if temp_column else 0
    ranked = sorted(
        records,
        key=lambda record: int(record.get(usage_column) or 0) if usage_column else 0,
        reverse=True,
    )
    return {
        "total_bytes": total,
        "temporary_storage_bytes": temporary,
        "top": ranked[:8],
    }


def _status_path() -> Path:
    return Path(os.environ.get("SPARK_STATUS", "/out/spark_status.json"))


def _read_status() -> dict:
    path = _status_path()
    if not path.exists():
        return {}
    try:
        loaded = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError:
        return {}
    if not isinstance(loaded, dict):
        return {}
    return loaded


def _wait_for_report(report_path: Path) -> dict:
    """Block while Spark is rewriting, then return a report that has both layouts.

    `docker compose up` leaves both containers running. A compare started during
    write_monolith.py used to exit because DROP TABLE had removed the metadata
    file named in the previous report. The status file is the signal to wait.
    """
    timeout = int(os.environ.get("SPARK_WAIT_SECONDS", "3600"))
    deadline = time.monotonic() + timeout
    while True:
        status = _read_status()
        phase = status.get("phase")
        detail = status.get("detail") or ""
        if phase == "failed":
            raise SystemExit(f"[compare] Spark failed: {detail}")
        if phase not in SPARK_BUSY_PHASES:
            if not report_path.exists():
                raise SystemExit(
                    "[compare] Spark is idle and the layout report is missing. "
                    "In the Spark container run: bash /opt/jobs/run_pipeline.sh"
                )
            report = json.loads(report_path.read_text(encoding="utf-8"))
            if "monolith" not in report or "split" not in report:
                raise SystemExit(
                    "[compare] layout report has no split section yet. "
                    "In the Spark container run: bash /opt/jobs/run_pipeline.sh"
                )
            return report
        print(f"[compare] waiting; Spark phase={phase} {detail}")
        if time.monotonic() >= deadline:
            raise SystemExit(
                f"[compare] Spark is still in phase {phase} after {timeout}s. "
                "The Spark container is still up: docker compose exec spark bash"
            )
        time.sleep(STATUS_POLL_SECONDS)


def _explain_analyze(connection: duckdb.DuckDBPyConnection, sql: str) -> str:
    while True:
        try:
            cursor = connection.execute("EXPLAIN ANALYZE " + sql)
        except duckdb.Error as exc:
            message = str(exc)
            phase = _read_status().get("phase")
            if "metadata file not found" in message and phase in SPARK_BUSY_PHASES:
                print(f"[compare] metadata not published yet; Spark phase={phase}")
                time.sleep(STATUS_POLL_SECONDS)
                continue
            raise SystemExit(f"[compare] query failed:\n{message}") from None
        return "\n".join(" | ".join(str(cell) for cell in row) for row in cursor.fetchall())


def _disable_profiling(connection: duckdb.DuckDBPyConnection) -> None:
    try:
        connection.execute("PRAGMA disable_profiling")
    except duckdb.Error:
        connection.execute("PRAGMA enable_profiling='no_output'")


def _normalize_rows(rows: list[tuple]) -> list[dict]:
    normalized = []
    for category, row_count, amount_sum, payload_bytes in rows:
        normalized.append(
            {
                "category": int(category),
                "row_count": int(row_count),
                "amount_sum": float(amount_sum),
                "payload_bytes": int(payload_bytes),
            }
        )
    return normalized


def _same_aggregates(left: list[dict], right: list[dict]) -> bool:
    if len(left) != len(right):
        return False
    for first, second in zip(left, right):
        if first["category"] != second["category"]:
            return False
        if first["row_count"] != second["row_count"]:
            return False
        if first["payload_bytes"] != second["payload_bytes"]:
            return False
        if abs(first["amount_sum"] - second["amount_sum"]) > 0.001:
            return False
    return True


def _scan_metrics(explain_text: str, profile_text: str) -> dict:
    """Pull byte and file counts out of DuckDB's JSON explain plan.

    DuckDB 2.0 nests the counters. `query.total_bytes_scanned` and the
    ICEBERG_SCAN node's `bytes_scanned` are the Parquet bytes the scan
    touched. `io.total_bytes_read` also counts catalog and footer reads, so
    it is only a fallback. `system.peak_buffer_memory` is the buffer peak.

    DuckDB 1.5 put `total_bytes_read` and `system_peak_buffer_memory` on the
    root, and file counts in extra_info under "Total Files Read". A text
    plan still uses "Total Bytes Read: N".

    The profiling file is read after EXPLAIN ANALYZE, but DuckDB 2 flushes
    it when the next statement starts, so a following `duckdb_memory()` query
    overwrites it with `total_bytes_read: 0`. That profile is ignored.
    """
    found = {
        "bytes_read": None,
        "files_read": None,
        "files_skipped": None,
        "peak_buffer_bytes": None,
    }
    explain = _leading_json(explain_text)
    if explain:
        _fill_plan_metrics(explain, found)
    profile = _leading_json(profile_text)
    if profile and "duckdb_memory" not in str(profile.get("query_name", "")):
        _fill_plan_metrics(profile, found)
    if found["bytes_read"] is None:
        found["bytes_read"] = _metric(explain_text, BYTE_LABELS)
    if found["files_read"] is None:
        found["files_read"] = _metric(explain_text, FILES_READ_LABELS) or _metric(profile_text, FILES_READ_LABELS)
    if found["files_skipped"] is None:
        found["files_skipped"] = _metric(explain_text, FILES_SKIPPED_LABELS) or _metric(
            profile_text, FILES_SKIPPED_LABELS
        )
    return found


def _fill_plan_metrics(parsed: dict, found: dict) -> None:
    query = parsed.get("query")
    if found["bytes_read"] is None and isinstance(query, dict) and "total_bytes_scanned" in query:
        found["bytes_read"] = int(query["total_bytes_scanned"])
    system = parsed.get("system")
    if found["peak_buffer_bytes"] is None and isinstance(system, dict) and "peak_buffer_memory" in system:
        found["peak_buffer_bytes"] = int(system["peak_buffer_memory"])
    if found["bytes_read"] is None and "total_bytes_read" in parsed:
        found["bytes_read"] = int(parsed["total_bytes_read"])
    if found["peak_buffer_bytes"] is None and "system_peak_buffer_memory" in parsed:
        found["peak_buffer_bytes"] = int(parsed["system_peak_buffer_memory"])
    for node in _walk(parsed):
        if not isinstance(node, dict):
            continue
        info = node.get("extra_info")
        if isinstance(info, dict):
            files_read = _int_or_none(info.get("Total Files Read"))
            files_skipped = _int_or_none(info.get("Total Files Skipped"))
            if files_read is not None:
                found["files_read"] = files_read if found["files_read"] is None else max(found["files_read"], files_read)
            if files_skipped is not None:
                found["files_skipped"] = (
                    files_skipped if found["files_skipped"] is None else max(found["files_skipped"], files_skipped)
                )
            function = str(info.get("Function") or "")
            scanned = _int_or_none(node.get("bytes_scanned"))
            if scanned is not None and "ICEBERG" in function.upper():
                found["bytes_read"] = scanned


def _leading_json(text: str) -> dict | None:
    start = text.find("{")
    if start < 0:
        return None
    try:
        parsed = json.loads(text[start:])
    except json.JSONDecodeError:
        return None
    return parsed if isinstance(parsed, dict) else None


def _walk(node: object):
    if isinstance(node, dict):
        yield node
        for value in node.values():
            yield from _walk(value)
    elif isinstance(node, list):
        for value in node:
            yield from _walk(value)


def _int_or_none(value: object) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        digits = value.replace(",", "").strip()
        if digits.isdigit():
            return int(digits)
    return None


def _metric(text: str, labels: tuple[str, ...]) -> int | None:
    values: list[int] = []
    for label in labels:
        pattern = METRIC_PATTERN.format(label=re.escape(label))
        values.extend(int(match.replace(",", "")) for match in re.findall(pattern, text, flags=re.IGNORECASE))
    if not values:
        return None
    return max(values)


def _print_report(monolith: dict, split: dict) -> None:
    print()
    print(f"{'':20} {'monolith':>16} {'split':>16}")
    _print_line("files on disk", monolith["file_count"], split["file_count"])
    _print_line("bytes on disk", monolith["total_bytes"], split["total_bytes"])
    _print_line("bytes read", monolith["bytes_read"], split["bytes_read"])
    _print_line("peak buffer", monolith["peak_buffer_bytes"], split["peak_buffer_bytes"])
    _print_line("files read", monolith["files_read"], split["files_read"])
    _print_line("files skipped", monolith["files_skipped"], split["files_skipped"])
    _print_line("memory before", monolith["memory_before"]["total_bytes"], split["memory_before"]["total_bytes"])
    _print_line("memory after", monolith["memory_after"]["total_bytes"], split["memory_after"]["total_bytes"])
    _print_line(
        "temp after",
        monolith["memory_after"]["temporary_storage_bytes"],
        split["memory_after"]["temporary_storage_bytes"],
    )
    _print_line("row groups", len(monolith["row_groups"]), len(split["row_groups"]))
    _print_line("largest row group", _max_row_group(monolith), _max_row_group(split))
    print()
    print("[compare] aggregates")
    print(f"{'category':>10} {'rows':>12} {'amount':>16} {'payload_bytes':>16}")
    for row in monolith["rows"]:
        print(
            f"{row['category']:10d} {row['row_count']:12d} "
            f"{row['amount_sum']:16.0f} {row['payload_bytes']:16d}"
        )
    _print_row_groups("monolith", monolith["row_groups"])
    _print_row_groups("split", split["row_groups"])


def _print_row_groups(name: str, groups: list[dict]) -> None:
    if not groups:
        return
    print()
    print(f"[compare] {name} row groups (Parquet footer, not the query)")
    shown = groups[:40]
    for group in shown:
        print(
            f"  rg={group['row_group_id']} rows={group['rows_in_group']} "
            f"compressed={group['compressed_bytes']} "
            f"event_date={group['event_date_min']}..{group['event_date_max']}"
        )
    if len(groups) > len(shown):
        print(f"  ... {len(groups) - len(shown)} more row groups")


def _print_line(label: str, left: object, right: object) -> None:
    print(f"{label:20} {_cell(left):>16} {_cell(right):>16}")


def _cell(value: object) -> str:
    if value is None:
        return "n/a"
    if isinstance(value, int):
        return f"{value:,}"
    return str(value)


def _max_row_group(measurement: dict) -> int | None:
    groups = measurement["row_groups"]
    if not groups:
        return None
    return max(int(group["compressed_bytes"]) for group in groups)


def _public_measurement(measurement: dict) -> dict:
    """Drop the full explain text; the .txt file keeps it."""
    published = dict(measurement)
    published.pop("explain_path", None)
    return published


def _column(columns: list[str], name: str) -> str | None:
    for column in columns:
        if column.lower() == name:
            return column
    return None


def _sql_quote(value: str) -> str:
    return value.replace("'", "''")


def _json_ready(value: object) -> object:
    if isinstance(value, dict):
        return {str(key): _json_ready(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_ready(item) for item in value]
    if isinstance(value, (str, int, float)) or value is None:
        return value
    return str(value)


if __name__ == "__main__":
    main()
