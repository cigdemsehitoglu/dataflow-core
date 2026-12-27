from __future__ import annotations

import csv
import shutil
import sqlite3
from pathlib import Path

import pytest

from dataflow_core.multisource.config import load_multi_source_config
from dataflow_core.multisource.runner import run_multi_source_pipeline


def _configured_pipeline(project_root: Path, tmp_path: Path):
    config = load_multi_source_config(project_root / "examples/pharma_multi_source/pipeline.yml")
    export_config = config.exports.model_copy(update={
        "formats": ["csv"],
        "database": config.exports.database.model_copy(update={
            "path": tmp_path / "published" / "dataflow_products.sqlite",
        }),
    })
    return config.model_copy(update={"output_dir": tmp_path / "output", "exports": export_config})


def test_pharma_multi_source_integration_and_database_export(project_root: Path, tmp_path: Path) -> None:
    config = _configured_pipeline(project_root, tmp_path)
    result = run_multi_source_pipeline(config)

    assert result.status == "SUCCEEDED"
    assert result.source_count == 3
    assert result.processed_sources == 3
    assert result.reused_sources == 0
    assert result.input_rows == 13
    assert result.accepted_rows == 11
    assert result.rejected_rows == 2
    assert result.product_count == 4
    assert result.integrated_product_count == 4
    assert Path(result.database_path or "").is_file()

    run_dir = Path(result.run_directory or "")
    sales_quarantine = (run_dir / "sources/sales_transactions/quarantine/rejected.jsonl").read_text(encoding="utf-8")
    inventory_quarantine = (run_dir / "sources/inventory_snapshot/quarantine/rejected.jsonl").read_text(encoding="utf-8")
    assert "PRODUCT_NOT_FOUND" in sales_quarantine
    assert "PRODUCT_NOT_FOUND" in inventory_quarantine

    sales_summary_path = run_dir / "gold/product_sales_summary.csv"
    with sales_summary_path.open("r", encoding="utf-8", newline="") as handle:
        sales_summary = list(csv.DictReader(handle))
    product_1_cad = next(row for row in sales_summary if row["product_id"] == "PRD-0001" and row["currency"] == "CAD")
    assert float(product_1_cad["total_quantity_base"]) == 60.0
    assert float(product_1_cad["total_net_sales"]) == 250.0

    inventory_summary_path = run_dir / "gold/product_inventory_summary.csv"
    with inventory_summary_path.open("r", encoding="utf-8", newline="") as handle:
        inventory_summary = list(csv.DictReader(handle))
    product_2_stock = next(row for row in inventory_summary if row["product_id"] == "PRD-0002")
    assert float(product_2_stock["on_hand_quantity"]) == 300.0

    with sqlite3.connect(result.database_path) as connection:
        count = connection.execute("SELECT COUNT(*) FROM df_product_integrated").fetchone()[0]
        assert count == 4
        currency_total = connection.execute(
            "SELECT total_net_sales FROM df_product_sales_summary WHERE product_id='PRD-0001' AND currency='CAD'"
        ).fetchone()[0]
        assert currency_total == 250.0

    crosswalk_path = run_dir / "gold/product_identifier_crosswalk.csv"
    with crosswalk_path.open("r", encoding="utf-8", newline="") as handle:
        crosswalk = list(csv.DictReader(handle))
    assert len(crosswalk) == 12
    assert {row["identifier_type"] for row in crosswalk} == {"product_code", "ndc", "rxnorm_code"}

    schema_registry = config.output_dir / ".dataflow/schema_registry/product_master"
    assert any(schema_registry.glob("*.json"))
    reconciliation = run_dir / "metadata/reconciliation.json"
    assert reconciliation.is_file()


def test_multi_source_pipeline_skips_when_all_sources_are_unchanged(
    project_root: Path, tmp_path: Path
) -> None:
    config = _configured_pipeline(project_root, tmp_path)
    first = run_multi_source_pipeline(config)
    second = run_multi_source_pipeline(config)

    assert first.status == "SUCCEEDED"
    assert second.status == "SKIPPED"
    assert second.run_id == first.run_id
    assert second.processed_sources == 0
    assert second.reused_sources == 3


def test_only_changed_source_is_reprocessed(project_root: Path, tmp_path: Path) -> None:
    config = _configured_pipeline(project_root, tmp_path)
    first = run_multi_source_pipeline(config)

    original_sales = next(source for source in config.sources if source.source_id == "sales_transactions")
    changed_sales_path = tmp_path / "changed_sales.xlsx"
    shutil.copy2(original_sales.path, changed_sales_path)
    openpyxl = pytest.importorskip("openpyxl")
    workbook = openpyxl.load_workbook(changed_sales_path)
    worksheet = workbook["Transactions"]
    worksheet.append(["INV-7006", "SKU-001", "2026-11-06", "retail", 1, "BOX", 125.0, "CAD"])
    workbook.save(changed_sales_path)

    changed_sources = [
        source.model_copy(update={"path": changed_sales_path})
        if source.source_id == "sales_transactions" else source
        for source in config.sources
    ]
    changed_config = config.model_copy(update={"sources": changed_sources})
    second = run_multi_source_pipeline(changed_config)

    assert first.status == "SUCCEEDED"
    assert second.status == "SUCCEEDED"
    assert second.processed_sources == 1
    assert second.reused_sources == 2
    assert second.input_rows == 14


def test_product_master_change_invalidates_dependent_sources(project_root: Path, tmp_path: Path) -> None:
    config = _configured_pipeline(project_root, tmp_path)
    first = run_multi_source_pipeline(config)

    master = next(source for source in config.sources if source.source_id == "product_master")
    changed_master_path = tmp_path / "changed_product_master.csv"
    shutil.copy2(master.path, changed_master_path)
    with changed_master_path.open("a", encoding="utf-8", newline="") as handle:
        handle.write("PRD-0005,SKU-005,00055-5555-05,RXCUI-1005,Neurova,pregabalin,pregabalin,75 mg,capsule,30,US\n")
    changed_sources = [
        source.model_copy(update={"path": changed_master_path})
        if source.source_id == "product_master" else source
        for source in config.sources
    ]
    second = run_multi_source_pipeline(config.model_copy(update={"sources": changed_sources}))

    assert first.status == "SUCCEEDED"
    assert second.status == "SUCCEEDED"
    assert second.processed_sources == 3
    assert second.reused_sources == 0
    assert second.product_count == 5


def test_sqlite_connector_can_be_used_as_a_source(tmp_path: Path) -> None:
    database = tmp_path / "source.sqlite"
    with sqlite3.connect(database) as connection:
        connection.execute("CREATE TABLE source_products (sku TEXT, name TEXT)")
        connection.execute("INSERT INTO source_products VALUES ('SKU-1', 'Example')")

    from dataflow_core.connectors.database import SQLiteConnector

    result = SQLiteConnector().read(database, table_name="source_products")
    assert result.source_format == "sqlite"
    assert result.columns == ["sku", "name"]
    assert result.records == [{"sku": "SKU-1", "name": "Example"}]


def test_market_currency_policy_quarantines_currency_not_enabled_for_market(
    project_root: Path, tmp_path: Path
) -> None:
    config = _configured_pipeline(project_root, tmp_path)
    sales_source = next(source for source in config.sources if source.source_id == "sales_transactions")
    changed_path = tmp_path / "wrong_market_currency.xlsx"
    shutil.copy2(sales_source.path, changed_path)
    openpyxl = pytest.importorskip("openpyxl")
    workbook = openpyxl.load_workbook(changed_path)
    worksheet = workbook["Transactions"]
    worksheet.cell(2, 8, "USD")  # The first transaction is in Canada, where the profile allows CAD.
    workbook.save(changed_path)
    changed_sources = [
        source.model_copy(update={"path": changed_path})
        if source.source_id == "sales_transactions" else source
        for source in config.sources
    ]
    result = run_multi_source_pipeline(config.model_copy(update={"sources": changed_sources}))
    quarantine = Path(result.run_directory or "") / "sources/sales_transactions/quarantine/rejected.jsonl"
    assert "CURRENCY_NOT_ALLOWED" in quarantine.read_text(encoding="utf-8")


def test_product_identifier_collision_is_not_silently_matched(
    project_root: Path, tmp_path: Path
) -> None:
    config = _configured_pipeline(project_root, tmp_path)
    master_source = next(source for source in config.sources if source.source_id == "product_master")
    changed_master = tmp_path / "ambiguous_master.csv"
    shutil.copy2(master_source.path, changed_master)
    with changed_master.open("a", encoding="utf-8", newline="") as handle:
        handle.write("PRD-0005,SKU-001,00055-5555-05,RXCUI-1005,Neurova,pregabalin,pregabalin,75 mg,capsule,30,US\n")
    changed_sources = [
        source.model_copy(update={"path": changed_master})
        if source.source_id == "product_master" else source
        for source in config.sources
    ]
    result = run_multi_source_pipeline(config.model_copy(update={"sources": changed_sources}))
    sales_quarantine = Path(result.run_directory or "") / "sources/sales_transactions/quarantine/rejected.jsonl"
    assert "AMBIGUOUS_PRODUCT_MATCH" in sales_quarantine.read_text(encoding="utf-8")


def test_parquet_writer_round_trip(tmp_path: Path) -> None:
    pytest.importorskip("pyarrow")
    from dataflow_core.storage.writers import write_records

    path = tmp_path / "round_trip.parquet"
    write_records([{"product_id": "PRD-1", "quantity": 12.5}], ["product_id", "quantity"], path, "parquet")
    import pyarrow.parquet as parquet

    table = parquet.read_table(path)
    assert table.num_rows == 1
    assert table.to_pylist()[0]["product_id"] == "PRD-1"
