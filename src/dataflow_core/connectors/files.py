"""Local file connector implementations."""

from __future__ import annotations

import csv
import json
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any, cast

from dataflow_core.connectors.base import ReadResult, ReadStream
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


    def iter_read(
        self,
        path: Path,
        *,
        input_format: str = "auto",
        sheet_name: str | None = None,
        csv_delimiter: str = ",",
        batch_size: int = 65_536,
    ) -> ReadStream:
        """Return records incrementally without materializing the complete input.

        CSV, JSONL, XLSX, and Parquet are streamed. JSON arrays remain available
        through read(), because the standard-library JSON parser materializes
        the document before records can be yielded.
        """
        source = Path(path)
        if not source.is_file():
            raise ConnectorError(f"Input file does not exist: {source}")

        file_format = (
            source.suffix.lower().lstrip(".")
            if input_format == "auto"
            else input_format
        )
        if file_format == "json":
            raise ConnectorError(
                "Streaming JSON arrays is not supported; use read() or JSONL"
            )
        if file_format == "xls":
            raise ConnectorError(
                "Legacy XLS files are not supported; convert the file to XLSX"
            )
        if batch_size < 1:
            raise ConnectorError("batch_size must be greater than zero")

        try:
            if file_format == "csv":
                columns = self._csv_columns(source, csv_delimiter)
                records = self._iter_csv_records(source, csv_delimiter, columns)
            elif file_format == "jsonl":
                columns = []
                records = self._iter_jsonl_records(source, columns)
            elif file_format == "xlsx":
                columns = self._xlsx_columns(source, sheet_name)
                records = self._iter_xlsx_records(source, sheet_name, columns)
            elif file_format == "parquet":
                columns, records = self._iter_parquet_records(source, batch_size)
            else:
                raise ConnectorError(f"Unsupported streaming input format: {file_format}")
        except ConnectorError:
            raise
        except Exception as exc:
            raise ConnectorError(
                f"Failed to initialize streaming read for {source.name} "
                f"as {file_format}: {exc}"
            ) from exc

        stream = ReadStream(iter(()), columns, file_format)
        stream.records = self._count_stream_records(records, stream, source, file_format)
        return stream

    @staticmethod
    def _count_stream_records(
        records: Iterator[dict[str, Any]],
        stream: ReadStream,
        source: Path,
        file_format: str,
    ) -> Iterator[dict[str, Any]]:
        try:
            for record in records:
                stream.row_count += 1
                yield record
        except ConnectorError:
            raise
        except Exception as exc:
            raise ConnectorError(
                f"Failed to stream {source.name} as {file_format}: {exc}"
            ) from exc

    @staticmethod
    def _csv_columns(path: Path, delimiter: str) -> list[str]:
        with path.open("r", encoding="utf-8-sig", newline="") as handle:
            header = next(csv.reader(handle, delimiter=delimiter), None)
        if header is None:
            raise ConnectorError("CSV file has no header row")
        columns = [str(name) for name in header]
        if len(columns) != len(set(columns)):
            raise ConnectorError("CSV file contains duplicate column names")
        return columns

    @staticmethod
    def _iter_csv_records(
        path: Path, delimiter: str, columns: list[str]
    ) -> Iterator[dict[str, Any]]:
        with path.open("r", encoding="utf-8-sig", newline="") as handle:
            reader = csv.DictReader(handle, delimiter=delimiter)
            if (
                reader.fieldnames is None
                or [str(name) for name in reader.fieldnames] != columns
            ):
                raise ConnectorError(
                    "CSV header changed between stream initialization and read"
                )
            for record_number, row in enumerate(reader, start=2):
                if None in row:
                    raise ConnectorError(
                        f"CSV record {record_number} contains more values than the header"
                    )
                yield dict(row)

    @staticmethod
    def _iter_jsonl_records(
        path: Path, columns: list[str]
    ) -> Iterator[dict[str, Any]]:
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
                for column in value:
                    if column not in columns:
                        columns.append(column)
                yield value

    @staticmethod
    def _xlsx_columns(path: Path, sheet_name: str | None) -> list[str]:
        try:
            from openpyxl import load_workbook
        except ImportError as exc:
            raise ConnectorError(
                "XLSX support requires the optional dependency: "
                "pip install dataflow-core[excel]"
            ) from exc
        workbook = load_workbook(path, read_only=True, data_only=True)
        try:
            worksheet = (
                workbook[sheet_name]
                if sheet_name and sheet_name in workbook.sheetnames
                else workbook.active
            )
            if worksheet is None:
                raise ConnectorError("XLSX workbook has no active worksheet")
            header = next(worksheet.iter_rows(values_only=True), None)
            if not header:
                raise ConnectorError("XLSX worksheet is empty")
            columns = [
                str(value).strip() if value is not None else "" for value in header
            ]
            if any(not column for column in columns):
                raise ConnectorError("XLSX header contains an empty column name")
            if len(columns) != len(set(columns)):
                raise ConnectorError("XLSX worksheet contains duplicate column names")
            if sheet_name and sheet_name not in workbook.sheetnames:
                raise ConnectorError(f"Worksheet not found: {sheet_name}")
            return columns
        finally:
            workbook.close()

    @staticmethod
    def _iter_xlsx_records(
        path: Path, sheet_name: str | None, columns: list[str]
    ) -> Iterator[dict[str, Any]]:
        from openpyxl import load_workbook

        workbook = load_workbook(path, read_only=True, data_only=True)
        try:
            worksheet = workbook[sheet_name] if sheet_name else workbook.active
            if worksheet is None:
                raise ConnectorError("XLSX workbook has no active worksheet")
            iterator = worksheet.iter_rows(values_only=True)
            next(iterator, None)
            for row in iterator:
                if row is None or all(value is None for value in row):
                    continue
                padded = list(row[: len(columns)]) + [None] * max(
                    0, len(columns) - len(row)
                )
                yield dict(zip(columns, padded, strict=True))
        finally:
            workbook.close()

    @staticmethod
    def _iter_parquet_records(
        path: Path, batch_size: int
    ) -> tuple[list[str], Iterator[dict[str, Any]]]:
        try:
            import pyarrow.parquet as parquet
        except ImportError as exc:
            raise ConnectorError(
                "Parquet support requires the optional dependency: "
                "pip install dataflow-core[parquet]"
            ) from exc
        parquet_file = parquet.ParquetFile(path)
        columns = list(parquet_file.schema_arrow.names)

        def records() -> Iterator[dict[str, Any]]:
            for batch in parquet_file.iter_batches(batch_size=batch_size):
                yield from batch.to_pylist()

        return columns, records()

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
