"""Multi-source orchestration for configurable pharmaceutical data integration."""

from __future__ import annotations

import json
import os
import shutil
import sqlite3
import tempfile
from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, cast

from dataflow_core.connectors.registry import default_registry
from dataflow_core.engine.runner import _apply_mapping, _apply_transformations
from dataflow_core.exceptions import ConfigurationError, StorageError
from dataflow_core.multisource.config import MultiSourcePipelineConfig, SourceConfig
from dataflow_core.storage.atomic import atomic_write_json, dataset_lock
from dataflow_core.storage.writers import write_records
from dataflow_core.utils.hashing import sha256_file
from dataflow_core.validation.engine import validate_records


@dataclass(slots=True)
class MultiSourceRunResult:
    """Summary for a multi-source integration run."""

    pipeline_id: str
    pipeline_version: str
    run_id: str
    status: str
    source_count: int
    processed_sources: int
    reused_sources: int
    input_rows: int
    accepted_rows: int
    rejected_rows: int
    duplicate_rows: int
    product_count: int
    integrated_product_count: int
    run_directory: str | None
    database_path: str | None
    message: str


class MultiSourceManifest:
    """Persist successful multi-source runs and per-source fingerprints."""

    def __init__(self, output_root: Path) -> None:
        self.path = output_root / ".dataflow" / "multisource_manifest.json"

    def read(self) -> dict[str, Any]:
        if not self.path.exists():
            return {"manifest_version": 1, "runs": []}
        try:
            payload = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise StorageError(f"Cannot read multi-source manifest: {exc}") from exc
        runs = payload.get("runs") if isinstance(payload, dict) else None
        if (
            not isinstance(payload, dict)
            or not isinstance(runs, list)
            or not all(isinstance(run, dict) for run in runs)
        ):
            raise StorageError("Multi-source manifest has an invalid structure")
        return cast(dict[str, Any], payload)

    def latest_success(self, pipeline_id: str) -> dict[str, Any] | None:
        for item in reversed(self.read()["runs"]):
            if item.get("pipeline_id") == pipeline_id and item.get("status") == "SUCCEEDED":
                return cast(dict[str, Any], item)
        return None

    def add_success(self, entry: dict[str, Any]) -> None:
        payload = self.read()
        payload["runs"].append(entry)
        payload["runs"] = payload["runs"][-100:]
        atomic_write_json(self.path, payload)


def _publish_staged_directory(stage_dir: Path, final_dir: Path) -> None:
    """Publish a staged run, with a copy fallback for Windows rename locks.

    A run directory is immutable once published. The manifest is updated only
    after this function succeeds, so a copy-based fallback remains safe: a
    partially copied destination is removed and never registered as a run.
    """
    final_dir.parent.mkdir(parents=True, exist_ok=True)
    if final_dir.exists():
        raise StorageError(f"Refusing to overwrite an existing run directory: {final_dir}")

    try:
        os.replace(stage_dir, final_dir)
        return
    except PermissionError as rename_error:
        # Windows can deny a directory rename when the filesystem scanner or
        # another process briefly holds a handle inside the staging tree.
        # Copying to the unique run path is a safe fallback because the run is
        # not made visible in the manifest until publication completes.
        try:
            shutil.copytree(stage_dir, final_dir)
        except OSError as copy_error:
            shutil.rmtree(final_dir, ignore_errors=True)
            raise StorageError(
                "Could not publish the staged run directory. The directory rename "
                f"failed ({rename_error}) and the copy fallback also failed ({copy_error}). "
                "Check Windows permissions and file locks under the output directory."
            ) from copy_error
        shutil.rmtree(stage_dir, ignore_errors=True)


def run_multi_source_pipeline(
    config: MultiSourcePipelineConfig,
    *,
    force: bool = False,
) -> MultiSourceRunResult:
    """Ingest, standardize, link, aggregate, and publish configured sources."""

    output_root = config.output_dir.expanduser().resolve()
    for source in config.sources:
        source_path = source.path.expanduser().resolve()
        if not source_path.is_file():
            raise ConfigurationError(f"Source file does not exist for {source.source_id}: {source_path}")
        if output_root == source_path or output_root in source_path.parents:
            raise ConfigurationError("Output directory cannot contain a source input file")

    source_map = {source.source_id: source for source in config.sources}
    ordered_sources = _topological_order(source_map)
    source_hashes = {source.source_id: sha256_file(source.path.resolve()) for source in ordered_sources}
    configuration_fingerprint = _json_hash({
        "product_master": config.product_master.model_dump(mode="json"),
        "currency_policy": config.currency_policy.model_dump(mode="json"),
        "quantity_policy": config.quantity_policy.model_dump(mode="json"),
        "exports": config.exports.model_dump(mode="json"),
    })
    fingerprints: dict[str, str] = {}
    for source in ordered_sources:
        dependency_hashes = {dep: fingerprints[dep] for dep in source.depends_on}
        fingerprints[source.source_id] = _source_fingerprint(config, source, source_hashes[source.source_id], dependency_hashes)

    manifest = MultiSourceManifest(output_root)
    lock_path = output_root / ".dataflow" / "locks" / f"{config.pipeline_id}.multisource.lock"
    with dataset_lock(lock_path):
        previous = manifest.latest_success(config.pipeline_id)
        compatible_previous = bool(
            previous
            and previous.get("pipeline_version") == config.pipeline_version
            and previous.get("configuration_fingerprint") == configuration_fingerprint
            and all(
                previous.get("sources", {}).get(source_id, {}).get("fingerprint") == fingerprint
                for source_id, fingerprint in fingerprints.items()
            )
        )
        if (
            previous is not None
            and compatible_previous
            and not force
            and _previous_run_outputs_exist(previous)
        ):
            previous_source_stats = previous.get("source_stats", {})
            return MultiSourceRunResult(
                pipeline_id=config.pipeline_id,
                pipeline_version=config.pipeline_version,
                run_id=previous["run_id"],
                status="SKIPPED",
                source_count=len(config.sources),
                processed_sources=0,
                reused_sources=len(config.sources),
                input_rows=sum(int(v.get("input_rows", 0)) for v in previous_source_stats.values()),
                accepted_rows=sum(int(v.get("accepted_rows", 0)) for v in previous_source_stats.values()),
                rejected_rows=sum(int(v.get("rejected_rows", 0)) for v in previous_source_stats.values()),
                duplicate_rows=sum(int(v.get("duplicate_rows", 0)) for v in previous_source_stats.values()),
                product_count=int(previous.get("product_count", 0)),
                integrated_product_count=int(previous.get("integrated_product_count", 0)),
                run_directory=previous.get("run_directory"),
                database_path=previous.get("database_path"),
                message="All source fingerprints are unchanged; the previous successful data products were reused.",
            )

        run_timestamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
        aggregate_hash = _json_hash(fingerprints)
        run_id = f"{run_timestamp}-{aggregate_hash[:10]}"
        staging_root = output_root / ".dataflow" / "staging"
        staging_root.mkdir(parents=True, exist_ok=True)
        stage_dir = Path(tempfile.mkdtemp(prefix=f"{run_id}-", dir=staging_root))
        final_dir = output_root / "runs" / config.pipeline_id / run_id
        final_dir.parent.mkdir(parents=True, exist_ok=True)
        previous_sources = (previous or {}).get("sources", {})
        source_stats: dict[str, dict[str, Any]] = {}
        accepted_by_source: dict[str, list[dict[str, Any]]] = {}
        processed_count = 0
        reused_count = 0

        try:
            product_index: dict[str, dict[str, dict[str, Any]]] | None = None
            master_source_id = config.product_master.master_source_id
            for source in ordered_sources:
                source_fingerprint = fingerprints[source.source_id]
                old_entry = previous_sources.get(source.source_id, {})
                source_stage_dir = stage_dir / "sources" / source.source_id
                old_source_dir = Path(old_entry["source_directory"]) if old_entry.get("source_directory") else None
                can_reuse = (
                    not force
                    and previous
                    and previous.get("pipeline_version") == config.pipeline_version
                    and old_entry.get("fingerprint") == source_fingerprint
                    and old_source_dir is not None
                    and old_source_dir.is_dir()
                    and (old_source_dir / "silver" / "accepted.jsonl").is_file()
                )
                if can_reuse and old_source_dir is not None:
                    source_stage_dir.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copytree(old_source_dir, source_stage_dir)
                    accepted_rows = _read_jsonl(source_stage_dir / "silver" / "accepted.jsonl")
                    stats = dict(old_entry.get("stats", {}))
                    reused_count += 1
                else:
                    source_stage_dir.mkdir(parents=True, exist_ok=True)
                    if source.source_id == master_source_id:
                        master_rows, stats = _process_source(
                            source,
                            source_stage_dir,
                            config,
                            product_index=None,
                        )
                        accepted_rows = master_rows
                        product_index = _build_product_index(config, accepted_rows)
                    else:
                        if product_index is None:
                            raise ConfigurationError("Product master must be processed before dependent sources")
                        accepted_rows, stats = _process_source(
                            source,
                            source_stage_dir,
                            config,
                            product_index=product_index,
                        )
                    processed_count += 1
                if source.source_id == master_source_id and product_index is None:
                    product_index = _build_product_index(config, accepted_rows)
                accepted_by_source[source.source_id] = accepted_rows
                source_stats[source.source_id] = stats
                _write_source_metadata(
                    source_stage_dir,
                    source,
                    source_hashes[source.source_id],
                    source_fingerprint,
                    fingerprints,
                    stats,
                )

            if product_index is None:
                raise ConfigurationError("No valid product master index was produced")

            master_records = accepted_by_source[master_source_id]
            sales_records = [
                row for source in ordered_sources if source.domain == "sales"
                for row in accepted_by_source[source.source_id]
            ]
            inventory_records = [
                row for source in ordered_sources if source.domain == "inventory"
                for row in accepted_by_source[source.source_id]
            ]
            identifier_columns = config.product_master.identifier_columns
            marts = _build_data_products(
                master_records,
                sales_records,
                inventory_records,
                identifier_columns=identifier_columns,
                identifier_normalization=config.product_master.normalize_identifiers,
            )
            reconciliation = _build_reconciliation(source_stats, marts, master_records)
            _assert_reconciliation(source_stats, marts, master_records)

            gold_dir = stage_dir / "gold"
            gold_dir.mkdir(parents=True, exist_ok=True)
            for table_name, rows in marts.items():
                columns = _columns_for(table_name, rows)
                for output_format in config.exports.formats:
                    write_records(rows, columns, gold_dir / f"{table_name}.{output_format}", output_format)
                _write_jsonl(gold_dir / f"{table_name}.jsonl", rows)
            write_records(
                reconciliation,
                _columns_for("source_reconciliation", reconciliation),
                gold_dir / "source_reconciliation.csv",
                "csv",
            )
            atomic_write_json(stage_dir / "metadata" / "reconciliation.json", {
                "source_reconciliation": reconciliation,
                "data_product_counts": {key: len(value) for key, value in marts.items()},
            })

            staged_database: Path | None = None
            published_database: Path | None = None
            if config.exports.database.enabled:
                staged_database = stage_dir / "database" / "dataflow_products.sqlite"
                staged_database.parent.mkdir(parents=True, exist_ok=True)
                _write_sqlite_database(staged_database, marts, reconciliation, config.exports.database.table_prefix)
                published_database = config.exports.database.path.expanduser().resolve()

            run_metadata = {
                "pipeline_id": config.pipeline_id,
                "pipeline_version": config.pipeline_version,
                "run_id": run_id,
                "status": "SUCCEEDED",
                "created_at": datetime.now(UTC).isoformat(),
                "source_stats": source_stats,
                "source_fingerprints": fingerprints,
                "configuration_fingerprint": configuration_fingerprint,
                "product_count": len(master_records),
                "integrated_product_count": len(marts["product_integrated"]),
                "database_path": str(published_database) if published_database else None,
                "data_products": {key: len(value) for key, value in marts.items()},
            }
            atomic_write_json(stage_dir / "metadata" / "run.json", run_metadata)
            _publish_staged_directory(stage_dir, final_dir)

            if staged_database and published_database:
                published_database.parent.mkdir(parents=True, exist_ok=True)
                temporary_db = published_database.with_name(f".{published_database.name}.{run_id}.tmp")
                shutil.copy2(final_dir / "database" / staged_database.name, temporary_db)
                os.replace(temporary_db, published_database)

            # Persist every observed schema contract as an immutable, content-addressed version.
            schema_registry_root = output_root / ".dataflow" / "schema_registry"
            for source in ordered_sources:
                schema_doc_path = final_dir / "sources" / source.source_id / "metadata" / "schema.json"
                schema_doc = json.loads(schema_doc_path.read_text(encoding="utf-8"))
                schema_fingerprint = str(schema_doc.get("schema_fingerprint") or "unknown")
                registry_path = schema_registry_root / source.source_id / f"{schema_fingerprint}.json"
                if not registry_path.exists():
                    atomic_write_json(registry_path, {
                        "source_id": source.source_id,
                        "dataset_id": source.dataset_id,
                        "schema_version": schema_fingerprint,
                        "first_seen_run_id": run_id,
                        **schema_doc,
                    })

            source_entries: dict[str, dict[str, Any]] = {}
            for source in ordered_sources:
                source_entries[source.source_id] = {
                    "fingerprint": fingerprints[source.source_id],
                    "source_sha256": source_hashes[source.source_id],
                    "source_directory": str(final_dir / "sources" / source.source_id),
                    "stats": source_stats[source.source_id],
                }
            manifest.add_success({
                **run_metadata,
                "run_directory": str(final_dir),
                "sources": source_entries,
            })
            total_input = sum(int(v["input_rows"]) for v in source_stats.values())
            total_accepted = sum(int(v["accepted_rows"]) for v in source_stats.values())
            total_rejected = sum(int(v["rejected_rows"]) for v in source_stats.values())
            total_duplicates = sum(int(v["duplicate_rows"]) for v in source_stats.values())
            return MultiSourceRunResult(
                pipeline_id=config.pipeline_id,
                pipeline_version=config.pipeline_version,
                run_id=run_id,
                status="SUCCEEDED",
                source_count=len(config.sources),
                processed_sources=processed_count,
                reused_sources=reused_count,
                input_rows=total_input,
                accepted_rows=total_accepted,
                rejected_rows=total_rejected,
                duplicate_rows=total_duplicates,
                product_count=len(master_records),
                integrated_product_count=len(marts["product_integrated"]),
                run_directory=str(final_dir),
                database_path=str(published_database) if published_database else None,
                message="Multi-source pipeline completed; source outputs and integrated data products were published.",
            )
        except Exception:
            shutil.rmtree(stage_dir, ignore_errors=True)
            raise


def _process_source(
    source: SourceConfig,
    source_dir: Path,
    pipeline: MultiSourcePipelineConfig,
    product_index: dict[str, dict[str, dict[str, Any]]] | None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    registry = default_registry()
    if source.format == "sqlite":
        connector = registry.get("database.sqlite")
        read_result = connector.read(source.path.resolve(), table_name=source.table_name)
    else:
        connector = registry.get("file.local")
        read_result = connector.read(
            source.path.resolve(),
            input_format=source.format,
            sheet_name=source.sheet_name,
            json_records_key=source.json_records_key,
            csv_delimiter=source.csv_delimiter,
        )
    mapped_rows, columns = _apply_mapping(
        read_result.records,
        read_result.columns,
        source.column_mapping,
        source.keep_unmapped_columns,
    )
    _apply_transformations(mapped_rows, source.transformations)
    pre_errors: dict[int, list[dict[str, Any]]] = defaultdict(list)

    if source.domain != "product_master":
        assert product_index is not None
        id_column = pipeline.product_master.canonical_id_column
        if id_column not in columns:
            columns.append(id_column)
        for row_number, row in enumerate(mapped_rows, start=1):
            matches: set[str] = set()
            ambiguous = False
            for rule in source.product_match_rules:
                raw_value = row.get(rule.source_column)
                if raw_value is None or str(raw_value).strip() == "":
                    continue
                key = _normalize_identifier(raw_value, pipeline.product_master.normalize_identifiers)
                lookup = product_index.get(rule.master_column, {})
                entry = lookup.get(key)
                if entry is None:
                    continue
                if entry.get("ambiguous"):
                    ambiguous = True
                elif entry.get("product_id"):
                    matches.add(str(entry["product_id"]))
            if ambiguous or len(matches) > 1:
                pre_errors[row_number].append({
                    "code": "AMBIGUOUS_PRODUCT_MATCH",
                    "column": None,
                    "message": "Source identifiers resolve to multiple canonical products or an ambiguous master-data alias.",
                })
            elif not matches:
                pre_errors[row_number].append({
                    "code": "PRODUCT_NOT_FOUND",
                    "column": id_column,
                    "message": "No product-master record matched the configured source identifiers.",
                })
            else:
                row[id_column] = next(iter(matches))

    _apply_currency_policy(mapped_rows, columns, pipeline, pre_errors)
    _apply_quantity_policy(mapped_rows, columns, source, pipeline, pre_errors)
    try:
        report, output_columns = validate_records(
            mapped_rows,
            columns,
            source.contract,
            pre_validation_errors=dict(pre_errors),
        )
    except ValueError as exc:
        raise ConfigurationError(f"Contract failed for source {source.source_id}: {exc}") from exc

    bronze_dir = source_dir / "bronze"
    silver_dir = source_dir / "silver"
    quarantine_dir = source_dir / "quarantine"
    bronze_dir.mkdir(parents=True, exist_ok=True)
    silver_dir.mkdir(parents=True, exist_ok=True)
    quarantine_dir.mkdir(parents=True, exist_ok=True)
    shutil.copy2(source.path.resolve(), bronze_dir / source.path.name)
    _write_jsonl(silver_dir / "accepted.jsonl", report.accepted)
    _write_jsonl(quarantine_dir / "rejected.jsonl", report.rejected)
    for output_format in pipeline.exports.formats:
        write_records(
            report.accepted,
            output_columns,
            silver_dir / f"accepted.{output_format}",
            output_format,
        )

    stats = {
        "source_id": source.source_id,
        "dataset_id": source.dataset_id,
        "domain": source.domain,
        "source_format": read_result.source_format,
        "input_rows": report.input_rows,
        "accepted_rows": report.accepted_rows,
        "rejected_rows": report.rejected_rows,
        "duplicate_rows": report.duplicate_rows,
        "source_columns": read_result.columns,
        "standardized_columns": output_columns,
        "schema_fingerprint": _json_hash({
            "source_columns": read_result.columns,
            "standardized_columns": output_columns,
            "mapping": source.column_mapping,
            "contract": source.contract.model_dump(mode="json"),
        }),
        "reconciliation_passed": report.accepted_rows + report.rejected_rows == report.input_rows,
    }
    atomic_write_json(source_dir / "metadata" / "source_result.json", {
        **stats,
        "columns": output_columns,
        "source_path": str(source.path.resolve()),
        "completed_at": datetime.now(UTC).isoformat(),
    })
    return report.accepted, stats


def _apply_currency_policy(
    rows: list[dict[str, Any]],
    columns: list[str],
    pipeline: MultiSourcePipelineConfig,
    errors: dict[int, list[dict[str, Any]]],
) -> None:
    policy = pipeline.currency_policy
    if policy.column not in columns:
        return
    fallback_allowed = {code.upper() for code in policy.allowed_codes}
    market_allow_lists = {
        market.strip().upper(): {code.upper() for code in codes}
        for market, codes in policy.allowed_codes_by_market.items()
    }
    for index, row in enumerate(rows, start=1):
        value = row.get(policy.column)
        if value is None or str(value).strip() == "":
            continue
        normalized = str(value).strip().upper() if policy.uppercase else str(value).strip()
        row[policy.column] = normalized
        market = str(row.get(policy.market_column, "")).strip().upper() if policy.market_column else ""
        allowed = market_allow_lists.get(market, fallback_allowed)
        if normalized not in allowed:
            errors[index].append({
                "code": "CURRENCY_NOT_ALLOWED",
                "column": policy.column,
                "message": f"Currency {normalized!r} is not enabled for market {market or 'DEFAULT'}.",
            })


def _apply_quantity_policy(
    rows: list[dict[str, Any]],
    columns: list[str],
    source: SourceConfig,
    pipeline: MultiSourcePipelineConfig,
    errors: dict[int, list[dict[str, Any]]],
) -> None:
    policy = pipeline.quantity_policy
    if source.domain not in policy.applies_to:
        return
    if policy.value_column not in columns or policy.unit_column not in columns:
        return
    if policy.output_value_column not in columns:
        columns.append(policy.output_value_column)
    if policy.output_unit_column not in columns:
        columns.append(policy.output_unit_column)
    factors = {unit.strip().upper(): factor for unit, factor in policy.conversions.items()}
    product_factors = {
        product_id.strip().upper(): {unit.strip().upper(): factor for unit, factor in values.items()}
        for product_id, values in policy.product_overrides.items()
    }
    base_unit = policy.base_unit.strip().upper()
    for index, row in enumerate(rows, start=1):
        raw_quantity = row.get(policy.value_column)
        raw_unit = row.get(policy.unit_column)
        if raw_quantity is None or str(raw_quantity).strip() == "":
            continue
        unit = str(raw_unit).strip().upper() if raw_unit is not None else ""
        product_id = str(row.get(pipeline.product_master.canonical_id_column, "")).strip().upper()
        factor = product_factors.get(product_id, {}).get(unit, factors.get(unit))
        if factor is None:
            errors[index].append({
                "code": "UNKNOWN_UNIT",
                "column": policy.unit_column,
                "message": f"Unit {unit!r} has no configured conversion to {base_unit}.",
            })
            continue
        try:
            quantity = float(raw_quantity)
            if not (float("-inf") < quantity < float("inf")):
                raise ValueError("Quantity must be finite")
            row[policy.output_value_column] = quantity * factor
            row[policy.output_unit_column] = base_unit
        except (TypeError, ValueError, OverflowError) as exc:
            errors[index].append({
                "code": "QUANTITY_CONVERSION_FAILED",
                "column": policy.value_column,
                "message": str(exc),
            })


def _build_product_index(
    pipeline: MultiSourcePipelineConfig,
    master_rows: list[dict[str, Any]],
) -> dict[str, dict[str, dict[str, Any]]]:
    id_column = pipeline.product_master.canonical_id_column
    if not master_rows:
        raise ConfigurationError("Product master contains no accepted records")
    master_columns = {
        rule.master_column
        for source in pipeline.sources
        if source.domain != "product_master"
        for rule in source.product_match_rules
    }
    index: dict[str, dict[str, dict[str, Any]]] = {column: {} for column in master_columns}
    for row in master_rows:
        product_id = row.get(id_column)
        if product_id is None or str(product_id).strip() == "":
            continue
        for column in master_columns:
            value = row.get(column)
            if value is None or str(value).strip() == "":
                continue
            key = _normalize_identifier(value, pipeline.product_master.normalize_identifiers)
            existing = index[column].get(key)
            if existing is None:
                index[column][key] = {"product_id": str(product_id), "ambiguous": False}
            elif existing.get("product_id") != str(product_id):
                existing["ambiguous"] = True
                existing["product_id"] = None
    return index


def _build_data_products(
    products: list[dict[str, Any]],
    sales: list[dict[str, Any]],
    inventory: list[dict[str, Any]],
    *,
    identifier_columns: list[str],
    identifier_normalization: str,
) -> dict[str, list[dict[str, Any]]]:
    sales_groups: dict[tuple[str, str, str], dict[str, Any]] = {}
    for row in sales:
        product_id = str(row["product_id"])
        currency = str(row.get("currency", "UNSPECIFIED"))
        base_unit = str(row.get("base_uom", "UNSPECIFIED"))
        sales_key = (product_id, currency, base_unit)
        group = sales_groups.setdefault(sales_key, {
            "product_id": product_id,
            "currency": currency,
            "base_uom": base_unit,
            "transaction_count": 0,
            "total_quantity_base": 0.0,
            "total_net_sales": 0.0,
        })
        group["transaction_count"] += 1
        group["total_quantity_base"] += float(row.get("quantity_base", row.get("quantity", 0)) or 0)
        group["total_net_sales"] += float(row.get("net_sales", 0) or 0)

    inventory_groups: dict[tuple[str, str], dict[str, Any]] = {}
    inventory_dates: list[date] = []
    for row in inventory:
        product_id = str(row["product_id"])
        base_unit = str(row.get("base_uom", "UNSPECIFIED"))
        inventory_key = (product_id, base_unit)
        group = inventory_groups.setdefault(inventory_key, {
            "product_id": product_id,
            "base_uom": base_unit,
            "on_hand_quantity": 0.0,
            "lot_count": 0,
            "earliest_expiry_date": None,
            "latest_snapshot_date": None,
        })
        group["on_hand_quantity"] += float(row.get("quantity_base", row.get("quantity", 0)) or 0)
        group["lot_count"] += 1
        expiry = _parse_date(row.get("expiry_date"))
        if expiry and (group["earliest_expiry_date"] is None or expiry.isoformat() < group["earliest_expiry_date"]):
            group["earliest_expiry_date"] = expiry.isoformat()
        snapshot = _parse_date(row.get("snapshot_date"))
        if snapshot:
            inventory_dates.append(snapshot)
            if group["latest_snapshot_date"] is None or snapshot.isoformat() > group["latest_snapshot_date"]:
                group["latest_snapshot_date"] = snapshot.isoformat()

    reference_date = max(inventory_dates) if inventory_dates else None
    if reference_date:
        for group in inventory_groups.values():
            expiry = _parse_date(group.get("earliest_expiry_date"))
            group["expired_lot_indicator"] = bool(expiry and expiry < reference_date)
            group["within_90_day_expiry_indicator"] = bool(
                expiry and reference_date <= expiry <= reference_date + timedelta(days=90)
            )
    else:
        for group in inventory_groups.values():
            group["expired_lot_indicator"] = None
            group["within_90_day_expiry_indicator"] = None

    sales_summary = sorted(sales_groups.values(), key=lambda r: (r["product_id"], r["currency"], r["base_uom"]))
    inventory_summary = sorted(inventory_groups.values(), key=lambda r: (r["product_id"], r["base_uom"]))
    alias_owners: dict[tuple[str, str], set[str]] = defaultdict(set)
    crosswalk_rows: list[dict[str, Any]] = []
    for product in products:
        product_id = str(product["product_id"])
        for identifier_column in identifier_columns:
            raw_identifier = product.get(identifier_column)
            if raw_identifier is None or str(raw_identifier).strip() == "":
                continue
            normalized_identifier = _normalize_identifier(raw_identifier, identifier_normalization)
            alias_owners[(identifier_column, normalized_identifier)].add(product_id)
            crosswalk_rows.append({
                "product_id": product_id,
                "identifier_type": identifier_column,
                "identifier_value": str(raw_identifier).strip(),
                "normalized_identifier": normalized_identifier,
                "match_status": "PENDING",
            })
    for crosswalk_row in crosswalk_rows:
        owners = alias_owners[(crosswalk_row["identifier_type"], crosswalk_row["normalized_identifier"]) ]
        crosswalk_row["match_status"] = "AMBIGUOUS" if len(owners) > 1 else "ACTIVE"
    sales_by_product: dict[str, list[dict[str, Any]]] = defaultdict(list)
    inventory_by_product: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in sales_summary:
        sales_by_product[row["product_id"]].append(row)
    for row in inventory_summary:
        inventory_by_product[row["product_id"]].append(row)

    integrated: list[dict[str, Any]] = []
    for product in products:
        product_id = str(product["product_id"])
        sales_rows = sales_by_product.get(product_id, [])
        inventory_rows = inventory_by_product.get(product_id, [])
        total_sales_by_currency: dict[str, float] = defaultdict(float)
        total_units_by_base: dict[str, float] = defaultdict(float)
        total_inventory_by_base: dict[str, float] = defaultdict(float)
        for row in sales_rows:
            total_sales_by_currency[row["currency"]] += row["total_net_sales"]
            total_units_by_base[row["base_uom"]] += row["total_quantity_base"]
        for row in inventory_rows:
            total_inventory_by_base[row["base_uom"]] += row["on_hand_quantity"]
        integrated.append({
            **product,
            "sales_transaction_count": sum(row["transaction_count"] for row in sales_rows),
            "sales_by_currency_json": json.dumps(total_sales_by_currency, sort_keys=True),
            "sales_quantity_by_base_unit_json": json.dumps(total_units_by_base, sort_keys=True),
            "inventory_by_base_unit_json": json.dumps(total_inventory_by_base, sort_keys=True),
            "inventory_lot_count": sum(row["lot_count"] for row in inventory_rows),
            "earliest_inventory_expiry": min(
                (row["earliest_expiry_date"] for row in inventory_rows if row["earliest_expiry_date"]),
                default=None,
            ),
        })

    return {
        "product_catalog": products,
        "product_identifier_crosswalk": crosswalk_rows,
        "product_sales_summary": sales_summary,
        "product_inventory_summary": inventory_summary,
        "product_integrated": integrated,
    }


def _build_reconciliation(
    source_stats: dict[str, dict[str, Any]],
    marts: dict[str, list[dict[str, Any]]],
    products: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    return [
        {
            "source_id": source_id,
            "input_rows": stats["input_rows"],
            "accepted_rows": stats["accepted_rows"],
            "rejected_rows": stats["rejected_rows"],
            "duplicate_rows": stats["duplicate_rows"],
            "reconciled": stats["input_rows"] == stats["accepted_rows"] + stats["rejected_rows"],
        }
        for source_id, stats in sorted(source_stats.items())
    ] + [{
        "source_id": "__data_products__",
        "input_rows": len(products),
        "accepted_rows": len(marts["product_catalog"]),
        "rejected_rows": 0,
        "duplicate_rows": 0,
        "reconciled": len(products) == len(marts["product_catalog"]),
    }]


def _assert_reconciliation(
    source_stats: dict[str, dict[str, Any]],
    marts: dict[str, list[dict[str, Any]]],
    products: list[dict[str, Any]],
) -> None:
    for source_id, stats in source_stats.items():
        if stats["input_rows"] != stats["accepted_rows"] + stats["rejected_rows"]:
            raise StorageError(f"Source reconciliation failed for {source_id}")
    if len(products) != len(marts["product_catalog"]):
        raise StorageError("Product catalog reconciliation failed")
    product_ids = {str(row["product_id"]) for row in products}
    for mart_name in ("product_sales_summary", "product_inventory_summary"):
        unknown = {str(row["product_id"]) for row in marts[mart_name]} - product_ids
        if unknown:
            raise StorageError(f"{mart_name} contains unknown product IDs: {sorted(unknown)}")


def _write_sqlite_database(
    path: Path,
    marts: dict[str, list[dict[str, Any]]],
    reconciliation: list[dict[str, Any]],
    table_prefix: str,
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tables = {**marts, "source_reconciliation": reconciliation}
    with sqlite3.connect(path) as connection:
        for table_name, rows in tables.items():
            safe_name = f"{table_prefix}{table_name}"
            if not safe_name.replace("_", "").isalnum():
                raise StorageError(f"Unsafe SQLite table name: {safe_name}")
            columns = _columns_for(table_name, rows)
            type_map = _infer_sqlite_types(rows, columns)
            column_sql = ", ".join(
                f'"{column.replace(chr(34), chr(34) * 2)}" {type_map[column]}'
                for column in columns
            )
            connection.execute(f'DROP TABLE IF EXISTS "{safe_name}"')
            connection.execute(f'CREATE TABLE "{safe_name}" ({column_sql})')
            if rows:
                placeholders = ", ".join("?" for _ in columns)
                sql = f'INSERT INTO "{safe_name}" VALUES ({placeholders})'
                values = [tuple(_sqlite_value(row.get(column)) for column in columns) for row in rows]
                connection.executemany(sql, values)
        connection.commit()


def _infer_sqlite_types(rows: list[dict[str, Any]], columns: list[str]) -> dict[str, str]:
    types: dict[str, str] = {}
    for column in columns:
        values = [row.get(column) for row in rows if row.get(column) is not None]
        if values and all(isinstance(value, bool) for value in values):
            types[column] = "INTEGER"
        elif values and all(isinstance(value, (int, bool)) for value in values):
            types[column] = "INTEGER"
        elif values and all(isinstance(value, (int, float, bool)) for value in values):
            types[column] = "REAL"
        else:
            types[column] = "TEXT"
    return types


def _sqlite_value(value: Any) -> Any:
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, (dict, list, tuple)):
        return json.dumps(value, ensure_ascii=False, default=str)
    return value


def _source_fingerprint(
    pipeline: MultiSourcePipelineConfig,
    source: SourceConfig,
    source_sha256: str,
    dependency_hashes: dict[str, str],
) -> str:
    source_payload = source.model_dump(mode="json", exclude={"path"})
    payload: dict[str, Any] = {
        "source_sha256": source_sha256,
        "source_config": source_payload,
        "dependencies": dependency_hashes,
        "master_data": pipeline.product_master.model_dump(mode="json"),
    }
    if source.domain in pipeline.quantity_policy.applies_to:
        payload["quantity_policy"] = pipeline.quantity_policy.model_dump(mode="json")
    if source.domain == "sales":
        payload["currency_policy"] = pipeline.currency_policy.model_dump(mode="json")
    return _json_hash(payload)


def _json_hash(payload: Any) -> str:
    import hashlib

    serialized = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()


def _normalize_identifier(value: Any, strategy: str) -> str:
    normalized = str(value).strip()
    if strategy == "trim_upper":
        return normalized.upper()
    if strategy == "trim_casefold":
        return normalized.casefold()
    return normalized


def _topological_order(source_map: dict[str, SourceConfig]) -> list[SourceConfig]:
    output: list[SourceConfig] = []
    visited: set[str] = set()

    def visit(source_id: str) -> None:
        if source_id in visited:
            return
        for dependency in source_map[source_id].depends_on:
            visit(dependency)
        visited.add(source_id)
        output.append(source_map[source_id])

    for source_id in source_map:
        visit(source_id)
    return output


def _read_jsonl(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    records: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as handle:
        for line in handle:
            if line.strip():
                value = json.loads(line)
                if isinstance(value, dict):
                    records.append(value)
    return records


def _write_jsonl(path: Path, rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as handle:
        for row in rows:
            handle.write(json.dumps(row, ensure_ascii=False, default=str) + "\n")


def _columns_for(table_name: str, rows: list[dict[str, Any]]) -> list[str]:
    if not rows:
        return {
            "product_catalog": ["product_id"],
            "product_identifier_crosswalk": ["product_id", "identifier_type", "identifier_value", "normalized_identifier", "match_status"],
            "product_sales_summary": ["product_id", "currency", "base_uom", "transaction_count", "total_quantity_base", "total_net_sales"],
            "product_inventory_summary": ["product_id", "base_uom", "on_hand_quantity", "lot_count", "earliest_expiry_date", "latest_snapshot_date", "expired_lot_indicator", "within_90_day_expiry_indicator"],
            "product_integrated": ["product_id", "sales_transaction_count", "sales_by_currency_json", "sales_quantity_by_base_unit_json", "inventory_by_base_unit_json", "inventory_lot_count", "earliest_inventory_expiry"],
            "source_reconciliation": ["source_id", "input_rows", "accepted_rows", "rejected_rows", "duplicate_rows", "reconciled"],
        }.get(table_name, [])
    return list(dict.fromkeys(column for row in rows for column in row))


def _parse_date(value: Any) -> date | None:
    if value is None or str(value).strip() == "":
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    try:
        return date.fromisoformat(str(value)[:10])
    except ValueError:
        return None


def _write_source_metadata(
    source_dir: Path,
    source: SourceConfig,
    source_sha256: str,
    fingerprint: str,
    all_fingerprints: dict[str, str],
    stats: dict[str, Any],
) -> None:
    atomic_write_json(source_dir / "metadata" / "schema.json", {
        "schema_fingerprint": stats.get("schema_fingerprint"),
        "source_columns": stats.get("source_columns", []),
        "standardized_columns": stats.get("standardized_columns", []),
        "column_mapping": source.column_mapping,
        "contract": source.contract.model_dump(mode="json"),
    })
    atomic_write_json(source_dir / "metadata" / "source.json", {
        "source_id": source.source_id,
        "dataset_id": source.dataset_id,
        "source_sha256": source_sha256,
        "fingerprint": fingerprint,
        "dependencies": {dep: all_fingerprints[dep] for dep in source.depends_on},
        "stats": stats,
        "recorded_at": datetime.now(UTC).isoformat(),
    })


def _previous_run_outputs_exist(previous: dict[str, Any]) -> bool:
    run_dir = Path(previous.get("run_directory", ""))
    if not run_dir.is_dir():
        return False
    if not all(
        (Path(item.get("source_directory", "")) / "silver" / "accepted.jsonl").is_file()
        for item in previous.get("sources", {}).values()
    ):
        return False
    database_path = previous.get("database_path")
    return database_path is None or Path(database_path).is_file()
