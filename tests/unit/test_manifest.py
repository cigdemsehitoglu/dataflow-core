from pathlib import Path

import pytest

from dataflow_core.metadata.manifest import ManifestStore


def test_manifest_lookup_is_scoped_to_pipeline_and_dataset(tmp_path: Path) -> None:
    store = ManifestStore(tmp_path)
    entry = {
        "status": "SUCCEEDED",
        "source_sha256": "abc123",
        "pipeline_id": "pipeline.a",
        "dataset_id": "dataset.a",
        "pipeline_version": "1.0.0",
    }
    store.add_success(entry)

    assert store.find_success("abc123", "pipeline.a", "dataset.a", "1.0.0") == entry
    assert store.find_success("abc123", "pipeline.b", "dataset.a", "1.0.0") is None
    assert store.find_success("abc123", "pipeline.a", "dataset.b", "1.0.0") is None


@pytest.mark.parametrize("history_limit", [0, -1])
def test_manifest_rejects_non_positive_history_limit(
    tmp_path: Path,
    history_limit: int,
) -> None:
    with pytest.raises(ValueError, match="history_limit must be at least 1"):
        ManifestStore(tmp_path, history_limit=history_limit)


def test_manifest_history_limit_keeps_most_recent_runs(tmp_path: Path) -> None:
    store = ManifestStore(tmp_path, history_limit=2)
    for index in range(3):
        store.add_success(
            {
                "status": "SUCCEEDED",
                "source_sha256": f"hash-{index}",
                "pipeline_id": "pipeline.a",
                "dataset_id": "dataset.a",
                "pipeline_version": "1.0.0",
                "run_id": f"run-{index}",
            }
        )

    assert store.find_success("hash-0", "pipeline.a", "dataset.a", "1.0.0") is None
    retained = store.find_success("hash-1", "pipeline.a", "dataset.a", "1.0.0")
    assert retained is not None
    assert retained["run_id"] == "run-1"



@pytest.mark.parametrize("history_limit", [True, 1.5, "2"])
def test_manifest_rejects_non_integer_history_limit(
    tmp_path: Path,
    history_limit: object,
) -> None:
    with pytest.raises(TypeError, match="history_limit must be an integer"):
        ManifestStore(tmp_path, history_limit=history_limit)  # type: ignore[arg-type]
