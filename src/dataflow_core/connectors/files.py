
"""Local file connector implementations."""

from __future__ import annotations

import csv
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any, cast

from dataflow_core.connectors.base import ReadResult
from dataflow_core.exceptions import ConnectorError


class LocalFileConnector:
    """Read CSV, JSON, JSONL, XLSX, and Parquet files."""

    supported_formats: tuple[str, ...] = ("csv", "json", "jsonl", "xlsx", "parquet")

    def read(
        self,
        path: Path,
        *,
        input_format: str = "auto",
        sheet_name: str | None = None,
        json_records_key: str | None = None,
        csv_delimiter: str = ",",
        **_options: Any,
    ) -> ReadResult:
        source = Path(path)
        if not source.is_file():
            raise ConnectorError(f"Input file does not exist: {source}")

        file_format = (
            source.suffix.lower().lstrip(".")
            if input_format == "auto"
            else input_format
        )

        if file_format == "xls":
            raise ConnectorError(
                "Legacy XLS files are not supported; convert the file to XLSX"
            )

        try:
            if file_format == "csv":
                return self._read_csv(source, csv_delimiter)
            if file_format == "json":
                return self._read_json(source, json_records_key)
            if file_format == "jsonl":
                return self._read_jsonl(source)
            if file_format == "xlsx":
                return self._read_xlsx(source, sheet_name)
            if file_format == "parquet":
                return self._read_parquet(source)
        except ConnectorError:
            raise
        except Exception as exc:
            raise ConnectorError(
                f"Failed to read {source.name} as {file_format}: {exc}"
            ) from exc

        raise ConnectorError(f"Unsupported input format: {file_format}")

    @staticmethod
    def _read_csv(path: Path, delimiter: str) -> ReadResult:
        with path.open("r", encoding="utf-8-sig", newline="") as handle:
            reader = csv.DictReader(handle, delimiter=delimiter)
            if reader.fieldnames is None:
                raise ConnectorError("CSV file has no header row")

            columns = [str(name) for name in reader.fieldnames]
            if len(columns) != len(set(columns)):
                raise ConnectorError("CSV file contains duplicate column names")

            records = []
            for record_number, row in enumerate(reader, start=2):
                if None in row:
                    raise ConnectorError(
                        f"CSV record {record_number} contains more values than the header"
                    )
                records.append(dict(row))

        return ReadResult(records, columns, "csv", len(records))

    @staticmethod
    def _read_json(path: Path, records_key: str | None) -> ReadResult:
        payload = json.loads(path.read_text(encoding="utf-8-sig"))

        if records_key:
            if not isinstance(payload, dict) or records_key not in payload:
                raise ConnectorError(
                    f"JSON object does not contain records key: {records_key}"
                )
            payload = payload[records_key]

        if not isinstance(payload, list):
            raise ConnectorError(
                "JSON input must be an array of objects or define json_records_key"
            )

        records = LocalFileConnector._validate_json_records(payload)
        columns = list(dict.fromkeys(key for record in records for key in record))

        return ReadResult(records, columns, "json", len(records))

    @staticmethod
    def _read_jsonl(path: Path) -> ReadResult:
        records: list[dict[str, Any]] = []

        with path.open("r", encoding="utf-8-sig") as handle:
            for line_number, line in enumerate(handle, start=1):
                if not line.strip():
                    continue

                try:
                    value = json.loads(line)
                except json.JSONDecodeError as exc:
                    raise ConnectorError(
                        f"Invalid JSONL at line {line_number}: {exc}"
                    ) from exc

                if not isinstance(value, dict):
                    raise ConnectorError(
                        f"JSONL line {line_number} must contain an object"
                    )

                records.append(value)

        columns = list(dict.fromkeys(key for record in records for key in record))

        return ReadResult(records, columns, "jsonl", len(records))

    @staticmethod
    def _read_xlsx(path: Path, sheet_name: str | None) -> ReadResult:
        try:
            from openpyxl import load_workbook
        except ImportError as exc:
            raise ConnectorError(
                "XLSX support requires the optional dependency: "
                "pip install dataflow-core[excel]"
            ) from exc

        workbook = load_workbook(path, read_only=True, data_only=True)

        try:
            if sheet_name:
                if sheet_name not in workbook.sheetnames:
                    raise ConnectorError(f"Worksheet not found: {sheet_name}")
                worksheet = workbook[sheet_name]
            else:
                active_worksheet = workbook.active
                if active_worksheet is None:
                    raise ConnectorError("XLSX workbook has no active worksheet")
                worksheet = active_worksheet

            iterator = worksheet.iter_rows(values_only=True)
            header_values = next(iterator, None)

            if not header_values:
                raise ConnectorError("XLSX worksheet is empty")

            columns = [
                str(value).strip() if value is not None else ""
                for value in header_values
            ]

            if any(not column for column in columns):
                raise ConnectorError("XLSX header contains an empty column name")

            if len(columns) != len(set(columns)):
                raise ConnectorError(
                    "XLSX worksheet contains duplicate column names"
                )

            records: list[dict[str, Any]] = []

            for row in iterator:
                if row is None or all(value is None for value in row):
                    continue

                padded = list(row[: len(columns)]) + [None] * max(
                    0, len(columns) - len(row)
                )
                records.append(dict(zip(columns, padded, strict=True)))

            return ReadResult(records, columns, "xlsx", len(records))

        finally:
            workbook.close()

    @staticmethod
    def _read_parquet(path: Path) -> ReadResult:
        try:
            import pyarrow.parquet as parquet
        except ImportError as exc:
            raise ConnectorError(
                "Parquet support requires the optional dependency: "
                "pip install dataflow-core[parquet]"
            ) from exc

        read_table = cast(Callable[..., Any], parquet.read_table)
        table = read_table(path)
        records = table.to_pylist()

        return ReadResult(records, list(table.column_names), "parquet", len(records))

    @staticmethod
    def _validate_json_records(payload: list[Any]) -> list[dict[str, Any]]:
        records: list[dict[str, Any]] = []

        for index, value in enumerate(payload, start=1):
            if not isinstance(value, dict):
                raise ConnectorError(f"JSON array item {index} must be an object")
            records.append(value)

        return records

    def health_check(self) -> bool:
        return True
