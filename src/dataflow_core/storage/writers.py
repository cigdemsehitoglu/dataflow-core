"""Output writers for accepted and quarantined records."""

from __future__ import annotations

import csv
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any, cast

from dataflow_core.exceptions import StorageError


def write_records(
    records: list[dict[str, Any]],
    columns: list[str],
    path: Path,
    output_format: str,
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if output_format == "csv":
        _write_csv(records, columns, path)
    elif output_format == "jsonl":
        _write_jsonl(records, path)
    elif output_format == "parquet":
        _write_parquet(records, columns, path)
    else:
        raise StorageError(f"Unsupported output format: {output_format}")


def _write_csv(records: list[dict[str, Any]], columns: list[str], path: Path) -> None:
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns, extrasaction="ignore")
        writer.writeheader()
        for record in records:
            writer.writerow({key: _csv_value(record.get(key)) for key in columns})


def _write_jsonl(records: list[dict[str, Any]], path: Path) -> None:
    with path.open("w", encoding="utf-8", newline="\n") as handle:
        for record in records:
            handle.write(json.dumps(record, ensure_ascii=False, default=str) + "\n")


def _write_parquet(records: list[dict[str, Any]], columns: list[str], path: Path) -> None:
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError as exc:
        raise StorageError("Parquet output requires: pip install dataflow-core[parquet]") from exc
    try:
        if records:
            table = pa.Table.from_pylist(records)
        else:
            table = pa.table({column: pa.array([], type=pa.null()) for column in columns})
        write_table = cast(Callable[..., None], pq.write_table)
        write_table(table, path, compression="zstd")
    except Exception as exc:
        raise StorageError(f"Failed to write Parquet output: {exc}") from exc


def _csv_value(value: Any) -> Any:
    if isinstance(value, (dict, list, tuple)):
        return json.dumps(value, ensure_ascii=False, default=str)
    return value
