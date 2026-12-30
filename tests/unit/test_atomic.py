import json
from pathlib import Path

import pytest

from dataflow_core.storage import atomic
from dataflow_core.storage.atomic import atomic_write_json, dataset_lock


def test_atomic_write_json_replaces_existing_file(tmp_path: Path) -> None:
    path = tmp_path / "metadata" / "run.json"
    path.parent.mkdir()
    path.write_text('{"old": true}\n', encoding="utf-8")

    atomic_write_json(path, {"new": True})

    assert json.loads(path.read_text(encoding="utf-8")) == {"new": True}
    assert list(path.parent.glob(".run.json.*.tmp")) == []


def test_atomic_write_json_preserves_previous_file_when_write_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "run.json"
    original = '{"previous": true}\n'
    path.write_text(original, encoding="utf-8")

    def fail_dump(*args: object, **kwargs: object) -> None:
        raise OSError("simulated write failure")

    monkeypatch.setattr(atomic.json, "dump", fail_dump)

    with pytest.raises(OSError, match="simulated write failure"):
        atomic_write_json(path, {"replacement": True})

    assert path.read_text(encoding="utf-8") == original
    assert list(tmp_path.glob(".run.json.*.tmp")) == []


def test_dataset_lock_is_exclusive_and_preserves_existing_lock(
    tmp_path: Path,
) -> None:
    path = tmp_path / "locks" / "dataset.lock"

    with dataset_lock(path):
        assert path.is_file()
        with pytest.raises(FileExistsError):
            with dataset_lock(path):
                pass
        assert path.is_file()

    assert not path.exists()


def test_dataset_lock_is_removed_when_body_raises(tmp_path: Path) -> None:
    path = tmp_path / "dataset.lock"

    with pytest.raises(RuntimeError, match="simulated pipeline failure"):
        with dataset_lock(path):
            raise RuntimeError("simulated pipeline failure")

    assert not path.exists()



def test_atomic_write_json_rejects_non_finite_numbers_and_cleans_temp(
    tmp_path: Path,
) -> None:
    path = tmp_path / "run.json"

    with pytest.raises(ValueError, match="Out of range float values are not JSON compliant"):
        atomic_write_json(path, {"metric": float("nan")})

    assert not path.exists()
    assert list(tmp_path.glob(".run.json.*.tmp")) == []
