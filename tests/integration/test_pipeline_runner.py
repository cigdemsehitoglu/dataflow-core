from pathlib import Path
from typing import Any

import pytest

from dataflow_core.config import load_pipeline_config
from dataflow_core.engine.runner import run_pipeline
from dataflow_core.metadata.manifest import ManifestStore


def test_pharma_example_runs_and_is_idempotent(project_root: Path, tmp_path: Path) -> None:
    source_config = project_root / "examples/pharma_sales/pipeline.yml"
    config = load_pipeline_config(source_config)
    config = config.model_copy(
        update={
            "input_path": project_root / "examples/pharma_sales/data/sales_input.csv",
            "output_dir": tmp_path / "output",
            "output_format": "csv",
        }
    )

    first = run_pipeline(config)
    assert first.status == "SUCCEEDED"
    assert first.input_rows == 8
    assert first.accepted_rows == 4
    assert first.rejected_rows == 4
    assert first.duplicate_rows == 2
    assert Path(first.accepted_path or "").is_file()
    assert Path(first.quarantine_path or "").is_file()

    second = run_pipeline(config)
    assert second.status == "SKIPPED"
    assert second.run_id == first.run_id


def test_force_creates_new_run_for_same_source(project_root: Path, tmp_path: Path) -> None:
    config = load_pipeline_config(project_root / "examples/pharma_sales/pipeline.yml")
    config = config.model_copy(
        update={
            "input_path": project_root / "examples/pharma_sales/data/sales_input.csv",
            "output_dir": tmp_path / "output",
            "output_format": "csv",
        }
    )
    first = run_pipeline(config)
    second = run_pipeline(config, force=True)
    assert first.run_id != second.run_id
    assert second.status == "SUCCEEDED"


def test_manifest_failure_rolls_back_published_run(
    project_root: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = load_pipeline_config(project_root / "examples/pharma_sales/pipeline.yml")
    output_dir = tmp_path / "output"
    config = config.model_copy(
        update={
            "input_path": project_root / "examples/pharma_sales/data/sales_input.csv",
            "output_dir": output_dir,
            "output_format": "csv",
        }
    )

    def fail_add_success(self: ManifestStore, entry: dict[str, Any]) -> None:
        raise OSError("simulated manifest write failure")

    monkeypatch.setattr(ManifestStore, "add_success", fail_add_success)

    with pytest.raises(OSError, match="simulated manifest write failure"):
        run_pipeline(config)

    published_runs = output_dir / "runs" / config.dataset_id
    assert not published_runs.exists() or list(published_runs.iterdir()) == []
    assert not (output_dir / ".dataflow" / "manifests" / "runs.json").exists()
    assert not (output_dir / ".dataflow" / "locks" / f"{config.dataset_id}.lock").exists()
