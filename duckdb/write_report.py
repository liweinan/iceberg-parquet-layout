#!/usr/bin/env python3
"""Write out/REPORT.md from the Spark layout report and the DuckDB comparison.

compare.py calls this after it measures both layouts. Run it by itself when
the JSON is already on disk and you only want the write-up again:

    python3 /opt/duckdb/write_report.py

The numbers in the report are read from the JSON. Nothing here is a copy of
an older run.
"""

from __future__ import annotations

import json
import os
from pathlib import Path


def main() -> None:
    layout_path = Path(os.environ.get("LAYOUT_REPORT", "/out/layout_report.json"))
    result_path = Path(os.environ.get("COMPARE_RESULT", "/out/compare_result.json"))
    report_path = Path(os.environ.get("LEARNING_REPORT", "/out/REPORT.md"))
    if not layout_path.exists():
        raise SystemExit(f"Layout report not found at {layout_path}. Run the Spark jobs first.")
    if not result_path.exists():
        raise SystemExit(f"Comparison not found at {result_path}. Run compare.py first.")
    layout = json.loads(layout_path.read_text(encoding="utf-8"))
    result = json.loads(result_path.read_text(encoding="utf-8"))
    path = write_learning_report(layout, result, destination=report_path)
    print(f"[report] wrote {path}")


def write_learning_report(layout: dict, result: dict, destination: Path | None = None) -> Path:
    """Turn one finished comparison into a markdown report a reader can study."""
    path = destination or Path(os.environ.get("LEARNING_REPORT", "/out/REPORT.md"))
    explain_dir = path.parent
    monolith_scan = _scan_details(explain_dir / "explain_monolith.txt")
    split_scan = _scan_details(explain_dir / "explain_split.txt")
    text = _render(layout, result, monolith_scan, split_scan)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def _render(layout: dict, result: dict, monolith_scan: dict, split_scan: dict) -> str:
    monolith = result["monolith"]
    split = result["split"]
    passed = bool(result.get("passed"))
    lines: list[str] = []
    lines.append("# Layout comparison")
    lines.append("")
    lines.append(_verdict(layout, monolith, split, passed, split_scan))
    lines.append("")
    lines.append("## Engines")
    lines.append("")
    lines.append("| | |")
    lines.append("| --- | --- |")
    lines.append(f"| DuckDB | {_cell(result.get('duckdb_version'))} |")
    lines.append(f"| Spark | {_cell(layout.get('spark_version'))} |")
    lines.append(f"| Iceberg runtime | {_cell(layout.get('iceberg_version'))} |")
    lines.append(f"| Generated | {_cell(layout.get('generated_at'))} |")
    lines.append(f"| Payload target | {_cell(layout.get('data_size_mb'))} MiB |")
    lines.append(f"| Rows | {_num(layout.get('row_count'))} |")
    lines.append(f"| Filter | `event_date = {_cell(layout.get('filter_date'))}` |")
    lines.append("")
    lines.append("## Query")
    lines.append("")
    lines.append("Both layouts run the same statement. `payload` is in the select list so projection pushdown cannot drop the fat column.")
    lines.append("")
    lines.append("```sql")
    lines.append(str(monolith.get("sql", "")).strip())
    lines.append("```")
    lines.append("")
    lines.append("The split statement is the same text with the split table root and its metadata version.")
    lines.append("")
    lines.append("## Table")
    lines.append("")
    lines.append("The tables are unpartitioned. A partition directory would skip files for a reason that has nothing to do with Parquet statistics, so this lab does not use one.")
    lines.append("")
    lines.append("| Column | Role |")
    lines.append("| --- | --- |")
    lines.append("| `event_id` | Seed. Row `n` has `event_id = n`. |")
    lines.append("| `event_date` | `2024-01-01 + (event_id % 180)`. Filter, and the split sort key. |")
    lines.append("| `category` | `floor(event_id / 180) % 8`. Group key. Every day still has all eight groups. |")
    lines.append("| `amount` | `event_id % 10000`, stored as a double. Sums do not depend on row order. |")
    lines.append(f"| `payload` | {_num(layout.get('payload_bytes'))} salted bytes. Snappy cannot collapse them. |")
    lines.append("")
    filter_rows = _section(layout, "monolith").get("filter_date_row_count")
    lines.append(
        f"Spark counted {_num(filter_rows)} rows on the filter day. "
        "That count is computed from `event_date` alone, before DuckDB runs."
    )
    lines.append("")
    lines.append("## Parquet files")
    lines.append("")
    lines.append(_file_table(layout))
    lines.append("")
    lines.append(_layout_reading(layout))
    lines.append("")
    lines.append("## What DuckDB measured")
    lines.append("")
    lines.append("| | Monolith | Split |")
    lines.append("| --- | ---: | ---: |")
    lines.append(f"| Files on disk | {_num(monolith.get('file_count'))} | {_num(split.get('file_count'))} |")
    lines.append(f"| Bytes on disk | {_num(monolith.get('total_bytes'))} | {_num(split.get('total_bytes'))} |")
    lines.append(f"| Bytes read | {_num(monolith.get('bytes_read'))} | {_num(split.get('bytes_read'))} |")
    lines.append(f"| Files read | {_num(monolith.get('files_read'))} | {_num(split.get('files_read'))} |")
    lines.append(f"| Files skipped | {_num(monolith.get('files_skipped'))} | {_num(split.get('files_skipped'))} |")
    lines.append(f"| Peak buffer | {_num(monolith.get('peak_buffer_bytes'))} | {_num(split.get('peak_buffer_bytes'))} |")
    lines.append(
        f"| File cache after the scan | {_num(_cache_bytes(monolith))} | {_num(_cache_bytes(split))} |"
    )
    lines.append("")
    lines.append("### Scan operators")
    lines.append("")
    lines.append(_scan_section("Monolith", monolith_scan))
    lines.append("")
    lines.append(_scan_section("Split", split_scan))
    lines.append("")
    lines.append(_pushdown_reading(monolith, split, monolith_scan, split_scan))
    lines.append("")
    lines.append("## Aggregates")
    lines.append("")
    lines.append(_aggregate_table(monolith.get("rows") or [], split.get("rows") or []))
    lines.append("")
    lines.append("## Row groups in the footers")
    lines.append("")
    lines.append("These come from `parquet_metadata`, not from the query. A file DuckDB never opened still has a footer; this table is the layout, and the scan section above is what the query touched.")
    lines.append("")
    lines.append(_row_group_table("Monolith", monolith.get("row_groups") or []))
    lines.append("")
    lines.append(_row_group_table("Split", split.get("row_groups") or []))
    lines.append("")
    lines.append("## Where the numbers came from")
    lines.append("")
    lines.append("- `layout_report.json` — Spark's Iceberg file list and `event_date` bounds")
    lines.append("- `compare_result.json` — DuckDB byte counts, memory, and the aggregate rows")
    lines.append("- `explain_monolith.txt` and `explain_split.txt` — `EXPLAIN ANALYZE`")
    lines.append("")
    lines.append("Regenerate this page without re-running the query:")
    lines.append("")
    lines.append("```bash")
    lines.append("python3 /opt/duckdb/write_report.py")
    lines.append("```")
    lines.append("")
    return "\n".join(lines)


def _verdict(layout: dict, monolith: dict, split: dict, passed: bool, split_scan: dict) -> str:
    filter_day = layout.get("filter_date")
    mono_bytes = monolith.get("bytes_read")
    split_bytes = split.get("bytes_read")
    named = split_scan.get("filenames") or []
    short_names = ", ".join(_basename(name) for name in named) if named else "no filename recorded"
    if passed and isinstance(mono_bytes, int) and isinstance(split_bytes, int) and mono_bytes > 0:
        ratio = split_bytes / mono_bytes
        return (
            f"Passed. The filter is `{filter_day}`. "
            f"DuckDB read {_num(mono_bytes)} bytes from the monolith and {_num(split_bytes)} bytes from the split layout "
            f"({ratio:.3f} of the monolith read). "
            f"The split scan named {short_names}."
        )
    return (
        f"Did not pass. The filter is `{filter_day}`. "
        f"Monolith bytes read {_num(mono_bytes)}, split bytes read {_num(split_bytes)}. "
        f"The split scan named {short_names}."
    )


def _layout_reading(layout: dict) -> str:
    monolith_files = _section(layout, "monolith").get("files") or []
    split_files = _section(layout, "split").get("files") or []
    filter_day = str(layout.get("filter_date") or "")
    matching = [
        item for item in split_files
        if str(item.get("event_date_lower") or "") <= filter_day <= str(item.get("event_date_upper") or "")
    ]
    if not monolith_files or not split_files:
        return "The layout report does not yet have both file lists."
    mono = monolith_files[0]
    match_text = ", ".join(_basename(str(item.get("path"))) for item in matching) or "none"
    return (
        f"The monolith file spans {mono.get('event_date_lower')} through {mono.get('event_date_upper')} "
        f"({mono.get('event_date_span_days')} days), so its statistics match the filter. "
        f"Of the {len(split_files)} split files, the bounds that contain {filter_day} are: {match_text}. "
        "A split file written without sorting would still cover every day, and this test would fail."
    )


def _pushdown_reading(monolith: dict, split: dict, monolith_scan: dict, split_scan: dict) -> str:
    parts = [
        "Three different mechanisms show up in one plan.",
        "",
        "Manifest pruning happens before a Parquet footer is opened. DuckDB keeps a data file only when its `event_date` bounds contain the filter day. "
        f"The monolith scan named {_name_list(monolith_scan)}. The split scan named {_name_list(split_scan)}.",
        "",
        "Row-group pruning happens after a file is opened. Each file in this lab has one row group, and that row group's span is the file's span. "
        "The opened split file still matches, so its row group is read. The files that were not named never get this far.",
        "",
        "Projection pushdown is the column list on the scan. "
        f"Monolith projections: {_list(monolith_scan.get('projections'))}. "
        f"Split projections: {_list(split_scan.get('projections'))}. "
        "`payload` stays in that list because the query calls `octet_length(payload)`.",
    ]
    mono_rows = monolith_scan.get("rows_scanned")
    split_rows = split_scan.get("rows_scanned")
    if mono_rows is not None and mono_rows == split_rows:
        parts.append("")
        parts.append(
            f"Rows scanned is {_num(mono_rows)} on both scans. "
            "On DuckDB 2 this counter is the rows the scan emitted after the filter, so it matches on both layouts. "
            "It is not how much of each file was decompressed. Bytes scanned and the filename list are."
        )
    cache_mono = _cache_bytes(monolith)
    cache_split = _cache_bytes(split)
    if cache_mono is not None or cache_split is not None:
        parts.append("")
        parts.append(
            f"`EXTERNAL_FILE_CACHE` after the scan is {_num(cache_mono)} on the monolith and {_num(cache_split)} on the split. "
            "That tag tracks compressed bytes kept from the read. "
            f"Peak buffer ({_num(monolith.get('peak_buffer_bytes'))} vs {_num(split.get('peak_buffer_bytes'))}) is higher because decompressed pages are larger than the Snappy bytes."
        )
    skipped = split.get("files_skipped")
    if skipped is None:
        parts.append("")
        parts.append(
            "This DuckDB build did not report `Total Files Skipped`. "
            "A missing filename, plus a byte count close to one split file, is the skip."
        )
    return "\n".join(parts)


def _scan_section(title: str, scan: dict) -> str:
    if not scan:
        return f"**{title}.** No explain file was next to the report, so the operator details are absent."
    timing = scan.get("operator_timing")
    timing_text = f"{timing:.3f} s" if isinstance(timing, (int, float)) else "n/a"
    return "\n".join(
        [
            f"**{title}.**",
            f"- Filter: `{_cell(scan.get('filters'))}`",
            f"- Projections: {_list(scan.get('projections'))}",
            f"- Files named: {_name_list(scan)}",
            f"- Operator cardinality: {_num(scan.get('cardinality'))}",
            f"- Rows scanned: {_num(scan.get('rows_scanned'))}",
            f"- Bytes scanned: {_num(scan.get('bytes_scanned'))}",
            f"- Operator time: {timing_text}",
        ]
    )


def _file_table(layout: dict) -> str:
    rows = ["| Layout | File | Bytes | Records | event_date | Span |", "| --- | --- | ---: | ---: | --- | ---: |"]
    for name in ("monolith", "split"):
        for item in _section(layout, name).get("files") or []:
            rows.append(
                "| {layout} | `{file}` | {size} | {records} | {lower} .. {upper} | {span} |".format(
                    layout=name,
                    file=_basename(str(item.get("path"))),
                    size=_num(item.get("size_bytes")),
                    records=_num(item.get("record_count")),
                    lower=item.get("event_date_lower"),
                    upper=item.get("event_date_upper"),
                    span=item.get("event_date_span_days"),
                )
            )
    return "\n".join(rows)


def _aggregate_table(monolith_rows: list[dict], split_rows: list[dict]) -> str:
    split_by_category = {int(row["category"]): row for row in split_rows}
    lines = [
        "| category | monolith rows | split rows | monolith amount | split amount | payload bytes |",
        "| ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for row in monolith_rows:
        other = split_by_category.get(int(row["category"]), {})
        lines.append(
            f"| {int(row['category'])} | {_num(row.get('row_count'))} | {_num(other.get('row_count'))} | "
            f"{_num(row.get('amount_sum'))} | {_num(other.get('amount_sum'))} | {_num(row.get('payload_bytes'))} |"
        )
    if not monolith_rows:
        lines.append("| | | | | | |")
    return "\n".join(lines)


def _row_group_table(title: str, groups: list[dict]) -> str:
    if not groups:
        return f"**{title}.** No footer rows were recorded."
    lines = [f"**{title}.**", "", "| File | Rows | Compressed bytes | event_date |", "| --- | ---: | ---: | --- |"]
    for group in groups:
        lines.append(
            f"| `{_basename(str(group.get('file_name')))}` | {_num(group.get('rows_in_group'))} | "
            f"{_num(group.get('compressed_bytes'))} | {group.get('event_date_min')} .. {group.get('event_date_max')} |"
        )
    return "\n".join(lines)


def _scan_details(path: Path) -> dict:
    if not path.exists():
        return {}
    text = path.read_text(encoding="utf-8")
    parsed = _leading_json(text)
    if not parsed:
        return {"filenames": _s3_paths(text)}
    found: dict = {"filenames": [], "projections": None, "filters": None}
    for node in _walk(parsed):
        info = node.get("extra_info") if isinstance(node, dict) else None
        if not isinstance(info, dict):
            continue
        function = str(info.get("Function") or node.get("operator_name") or node.get("name") or "")
        if "ICEBERG" not in function.upper() and "SCAN" not in str(node.get("name") or "").upper():
            continue
        filenames = info.get("Filename(s)") or info.get("File") or info.get("Files")
        if isinstance(filenames, str):
            found["filenames"].extend(_s3_paths(filenames) or [filenames])
        elif isinstance(filenames, list):
            found["filenames"].extend(str(item) for item in filenames)
        if info.get("Projections") is not None:
            found["projections"] = info.get("Projections")
        if info.get("Filters") is not None:
            found["filters"] = info.get("Filters")
        cardinality = node.get("operator_cardinality", node.get("intermediate_rows"))
        if cardinality is not None:
            found["cardinality"] = cardinality
        rows_scanned = node.get("operator_rows_scanned", node.get("rows_scanned"))
        if rows_scanned is not None:
            found["rows_scanned"] = rows_scanned
        timing = node.get("operator_timing", node.get("timing"))
        if timing is not None:
            found["operator_timing"] = timing
        if node.get("bytes_scanned") is not None:
            found["bytes_scanned"] = node.get("bytes_scanned")
    if not found["filenames"]:
        found["filenames"] = _s3_paths(text)
    return found


def _cache_bytes(measurement: dict) -> int | None:
    after = measurement.get("memory_after") or {}
    for record in after.get("top") or []:
        if str(record.get("tag")) == "EXTERNAL_FILE_CACHE":
            value = record.get("memory_usage_bytes")
            if isinstance(value, int):
                return value
    return None


def _section(layout: dict, name: str) -> dict:
    section = layout.get(name)
    return section if isinstance(section, dict) else {}


def _name_list(scan: dict) -> str:
    names = scan.get("filenames") or []
    if not names:
        return "none recorded"
    return ", ".join(f"`{_basename(name)}`" for name in names)


def _list(value: object) -> str:
    if isinstance(value, list):
        return ", ".join(f"`{item}`" for item in value) if value else "none"
    if value is None:
        return "n/a"
    return f"`{value}`"


def _basename(path: str) -> str:
    return path.rstrip("/").rsplit("/", 1)[-1]


def _s3_paths(text: str) -> list[str]:
    found = []
    token = "s3://"
    start = 0
    while True:
        index = text.find(token, start)
        if index < 0:
            break
        end = index
        while end < len(text) and text[end] not in " \n\t\"',]}":
            end += 1
        found.append(text[index:end])
        start = end
    return found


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


def _num(value: object) -> str:
    if value is None:
        return "n/a"
    if isinstance(value, bool):
        return str(value)
    if isinstance(value, int):
        return f"{value:,}"
    if isinstance(value, float):
        if value.is_integer():
            return f"{int(value):,}"
        return f"{value:,.3f}"
    return str(value)


def _cell(value: object) -> str:
    if value is None or value == "":
        return "n/a"
    return str(value)


if __name__ == "__main__":
    main()
