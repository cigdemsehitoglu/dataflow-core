from pathlib import Path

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
