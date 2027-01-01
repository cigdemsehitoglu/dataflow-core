from pathlib import Path

import pytest

from dataflow_core.connectors.files import LocalFileConnector
from dataflow_core.exceptions import ConnectorError


def test_csv_reader_returns_records_and_column_metadata(tmp_path: Path) -> None:
    path = tmp_path / "valid.csv"
    path.write_text("id,name\n1,Ada\n2,Grace\n", encoding="utf-8")

    result = LocalFileConnector().read(path)

    assert result.records == [
        {"id": "1", "name": "Ada"},
        {"id": "2", "name": "Grace"},
    ]
    assert result.columns == ["id", "name"]
    assert result.source_format == "csv"
    assert result.row_count == 2


def test_csv_reader_rejects_records_with_more_values_than_header(
    tmp_path: Path,
) -> None:
    path = tmp_path / "extra_values.csv"
    path.write_text("id,name\n1,Ada,unexpected\n", encoding="utf-8")

    with pytest.raises(
        ConnectorError,
        match=r"CSV record 2 contains more values than the header",
    ):
        LocalFileConnector().read(path)
