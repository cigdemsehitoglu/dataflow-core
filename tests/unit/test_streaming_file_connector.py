from pathlib import Path

import pytest

from dataflow_core.connectors.files import LocalFileConnector
from dataflow_core.exceptions import ConnectorError


def test_csv_stream_yields_records_incrementally_and_tracks_count(
    tmp_path: Path,
) -> None:
    path = tmp_path / "sales.csv"
    path.write_text("id,name\n1,Ada\n2,Grace\n", encoding="utf-8")

    stream = LocalFileConnector().iter_read(path)

    assert stream.columns == ["id", "name"]
    assert stream.source_format == "csv"
    assert stream.row_count == 0
    assert next(stream.records) == {"id": "1", "name": "Ada"}
    assert stream.row_count == 1
    assert list(stream.records) == [{"id": "2", "name": "Grace"}]
    assert stream.row_count == 2


def test_csv_stream_rejects_rows_with_extra_values(tmp_path: Path) -> None:
    path = tmp_path / "extra.csv"
    path.write_text("id,name\n1,Ada,unexpected\n", encoding="utf-8")

    stream = LocalFileConnector().iter_read(path)

    with pytest.raises(
        ConnectorError,
        match=r"CSV record 2 contains more values than the header",
    ):
        list(stream.records)


def test_jsonl_stream_discovers_columns_as_records_are_consumed(
    tmp_path: Path,
) -> None:
    path = tmp_path / "events.jsonl"
    path.write_text(
        '{"id": 1}\n{"id": 2, "status": "ok"}\n',
        encoding="utf-8",
    )

    stream = LocalFileConnector().iter_read(path, input_format="jsonl")

    assert stream.columns == []
    assert next(stream.records) == {"id": 1}
    assert stream.columns == ["id"]
    assert list(stream.records) == [{"id": 2, "status": "ok"}]
    assert stream.columns == ["id", "status"]
    assert stream.row_count == 2


def test_json_array_streaming_requires_materialized_reader(
    tmp_path: Path,
) -> None:
    path = tmp_path / "records.json"
    path.write_text('[{"id": 1}]', encoding="utf-8")

    with pytest.raises(
        ConnectorError,
        match="Streaming JSON arrays is not supported",
    ):
        LocalFileConnector().iter_read(path)


def test_xlsx_stream_reads_rows_without_materializing_workbook(
    tmp_path: Path,
) -> None:
    openpyxl = pytest.importorskip("openpyxl")
    path = tmp_path / "records.xlsx"
    workbook = openpyxl.Workbook()
    worksheet = workbook.active
    worksheet.append(["id", "name"])
    worksheet.append([1, "Ada"])
    worksheet.append([2, "Grace"])
    workbook.save(path)
    workbook.close()

    stream = LocalFileConnector().iter_read(path)

    assert stream.columns == ["id", "name"]
    assert list(stream.records) == [
        {"id": 1, "name": "Ada"},
        {"id": 2, "name": "Grace"},
    ]
    assert stream.row_count == 2


def test_parquet_stream_reads_configurable_batches(tmp_path: Path) -> None:
    pa = pytest.importorskip("pyarrow")
    parquet = pytest.importorskip("pyarrow.parquet")
    path = tmp_path / "records.parquet"
    table = pa.Table.from_pylist(
        [{"id": 1, "name": "Ada"}, {"id": 2, "name": "Grace"}]
    )
    parquet.write_table(table, path)

    stream = LocalFileConnector().iter_read(path, batch_size=1)

    assert stream.columns == ["id", "name"]
    assert list(stream.records) == [
        {"id": 1, "name": "Ada"},
        {"id": 2, "name": "Grace"},
    ]
    assert stream.row_count == 2
