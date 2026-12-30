"""Initial local-file pipeline runner."""

from __future__ import annotations

import os
import shutil
import tempfile
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from dataflow_core.config import PipelineConfig
from dataflow_core.connectors.registry import ConnectorRegistry, default_registry
from dataflow_core.exceptions import ConcurrentRunError, ConfigurationError, StorageError
from dataflow_core.metadata.manifest import ManifestStore
from dataflow_core.storage.atomic import atomic_write_json, dataset_lock
from dataflow_core.storage.writers import write_records
from dataflow_core.utils.hashing import sha256_file
from dataflow_core.validation.engine import validate_records


@dataclass(slots=True)
class PipelineRunResult:
    """Summary returned after a pipeline execution."""

    pipeline_id: str
    dataset_id: str
    run_id: str
    status: str
    input_rows: int
    accepted_rows: int
    rejected_rows: int
    duplicate_rows: int
    source_sha256: str
    run_directory: str | None
    accepted_path: str | None
    quarantine_path: str | None
    message: str


def run_pipeline(
    config: PipelineConfig,
    *,
    force: bool = False,
    registry: ConnectorRegistry | None = None,
) -> PipelineRunResult:
    """Run a configured local-file pipeline with atomic publication and idempotency."""

    source_path = config.input_path.expanduser().resolve()
    output_root = config.output_dir.expanduser().resolve()
    if not source_path.is_file():
        raise ConfigurationError(f"Input file does not exist: {source_path}")
    if source_path == output_root or output_root in source_path.parents:
        raise ConfigurationError("Output directory cannot contain the source input file")

    source_hash = sha256_file(source_path)
    store = ManifestStore(output_root)
    run_lock_path = output_root / ".dataflow" / "locks" / f"{config.dataset_id}.lock"

    try:
        with dataset_lock(run_lock_path):
            previous = store.find_success(
                source_hash, config.pipeline_id, config.dataset_id, config.pipeline_version
            )
            if previous and not force:
                paths_exist = all(
                    value is None or Path(value).exists()
                    for value in (
                        previous.get("run_directory"),
                        previous.get("accepted_path"),
                        previous.get("quarantine_path"),
                    )
                )
                if paths_exist:
                    return PipelineRunResult(
                        pipeline_id=config.pipeline_id,
                        dataset_id=config.dataset_id,
                        run_id=str(previous["run_id"]),
                        status="SKIPPED",
                        input_rows=int(previous.get("input_rows", 0)),
                        accepted_rows=int(previous.get("accepted_rows", 0)),
                        rejected_rows=int(previous.get("rejected_rows", 0)),
                        duplicate_rows=int(previous.get("duplicate_rows", 0)),
                        source_sha256=source_hash,
                        run_directory=previous.get("run_directory"),
                        accepted_path=previous.get("accepted_path"),
                        quarantine_path=previous.get("quarantine_path"),
                        message="Unchanged source and pipeline version; previous successful output reused.",
                    )

            connector_registry = registry or default_registry()
            connector = connector_registry.get("file.local")
            read_result = connector.read(
                source_path,
                input_format=config.input_format,
                sheet_name=config.sheet_name,
                json_records_key=config.json_records_key,
                csv_delimiter=config.csv_delimiter,
            )
            mapped_records, mapped_columns = _apply_mapping(
                read_result.records,
                read_result.columns,
                config.column_mapping,
                config.keep_unmapped_columns,
            )
            unknown_transform_targets = sorted(set(config.transformations) - set(mapped_columns))
            if unknown_transform_targets:
                raise ConfigurationError(
                    "Transformation targets are not present after mapping: "
                    + ", ".join(unknown_transform_targets)
                )
            _apply_transformations(mapped_records, config.transformations)
            try:
                report, output_columns = validate_records(
                    mapped_records, mapped_columns, config.contract
                )
            except ValueError as exc:
                raise ConfigurationError(str(exc)) from exc

            timestamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
            run_id = f"{timestamp}-{source_hash[:10]}"
            staging_root = output_root / ".dataflow" / "staging"
            final_run_directory = output_root / "runs" / config.dataset_id / run_id
            staging_root.mkdir(parents=True, exist_ok=True)
            final_run_directory.parent.mkdir(parents=True, exist_ok=True)
            if final_run_directory.exists():
                raise StorageError(f"Run directory already exists: {final_run_directory}")

            stage_directory = Path(tempfile.mkdtemp(prefix=f"{run_id}-", dir=staging_root))
            try:
                bronze_path = stage_directory / "bronze" / source_path.name
                bronze_path.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(source_path, bronze_path)

                extension = config.output_format
                accepted_path = stage_directory / "silver" / f"accepted.{extension}"
                quarantine_path = stage_directory / "quarantine" / "rejected.jsonl"
                accepted_path.parent.mkdir(parents=True, exist_ok=True)
                quarantine_path.parent.mkdir(parents=True, exist_ok=True)
                write_records(report.accepted, output_columns, accepted_path, config.output_format)
                write_records(
                    report.rejected,
                    ["_dataflow_row_number", "_dataflow_errors", "record"],
                    quarantine_path,
                    "jsonl",
                )

                result_metadata = {
                    "pipeline_id": config.pipeline_id,
                    "pipeline_version": config.pipeline_version,
                    "source_id": config.source_id,
                    "dataset_id": config.dataset_id,
                    "run_id": run_id,
                    "status": "SUCCEEDED",
                    "source_path": str(source_path),
                    "source_file_name": source_path.name,
                    "source_format": read_result.source_format,
                    "source_sha256": source_hash,
                    "input_rows": report.input_rows,
                    "accepted_rows": report.accepted_rows,
                    "rejected_rows": report.rejected_rows,
                    "duplicate_rows": report.duplicate_rows,
                    "started_at": timestamp,
                    "completed_at": datetime.now(UTC).isoformat(),
                    "schema_columns": output_columns,
                }
                atomic_write_json(stage_directory / "metadata" / "run.json", result_metadata)
                final_run_directory.parent.mkdir(parents=True, exist_ok=True)
                os.replace(stage_directory, final_run_directory)
            except Exception:
                shutil.rmtree(stage_directory, ignore_errors=True)
                raise

            published_accepted = final_run_directory / "silver" / f"accepted.{extension}"
            published_quarantine = final_run_directory / "quarantine" / "rejected.jsonl"
            entry = {
                **result_metadata,
                "run_directory": str(final_run_directory),
                "accepted_path": str(published_accepted),
                "quarantine_path": str(published_quarantine),
            }
            try:
                store.add_success(entry)
            except Exception:
                shutil.rmtree(final_run_directory, ignore_errors=True)
                raise

            return PipelineRunResult(
                pipeline_id=config.pipeline_id,
                dataset_id=config.dataset_id,
                run_id=run_id,
                status="SUCCEEDED",
                input_rows=report.input_rows,
                accepted_rows=report.accepted_rows,
                rejected_rows=report.rejected_rows,
                duplicate_rows=report.duplicate_rows,
                source_sha256=source_hash,
                run_directory=str(final_run_directory),
                accepted_path=str(published_accepted),
                quarantine_path=str(published_quarantine),
                message="Pipeline completed and outputs were atomically published.",
            )
    except FileExistsError as exc:
        raise ConcurrentRunError(
            f"Another pipeline run is active for dataset {config.dataset_id}"
        ) from exc


def _apply_mapping(
    records: list[dict[str, Any]],
    source_columns: list[str],
    mapping: dict[str, str],
    keep_unmapped: bool,
) -> tuple[list[dict[str, Any]], list[str]]:
    missing_sources = sorted(set(mapping) - set(source_columns))
    if missing_sources:
        raise ConfigurationError(f"Mapped source columns are missing: {', '.join(missing_sources)}")
    mapped_columns: list[str] = []
    for column in source_columns:
        if column in mapping:
            mapped_columns.append(mapping[column])
        elif keep_unmapped:
            mapped_columns.append(column)
    if len(mapped_columns) != len(set(mapped_columns)):
        raise ConfigurationError("Column mapping produced duplicate target column names")
    mapped_records: list[dict[str, Any]] = []
    for record in records:
        target: dict[str, Any] = {}
        for source_column in source_columns:
            if source_column in mapping:
                target[mapping[source_column]] = record.get(source_column)
            elif keep_unmapped:
                target[source_column] = record.get(source_column)
        mapped_records.append(target)
    return mapped_records, mapped_columns


def _apply_transformations(
    records: list[dict[str, Any]],
    transformations: Mapping[str, Sequence[str]],
) -> None:
    for record in records:
        for column, operations in transformations.items():
            if column not in record or record[column] is None:
                continue
            value = record[column]
            for operation in operations:
                if operation == "trim":
                    value = value.strip() if isinstance(value, str) else value
                elif operation == "lowercase":
                    value = value.lower() if isinstance(value, str) else value
                elif operation == "uppercase":
                    value = value.upper() if isinstance(value, str) else value
                elif operation == "null_if_empty":
                    value = None if isinstance(value, str) and value.strip() == "" else value
            record[column] = value
