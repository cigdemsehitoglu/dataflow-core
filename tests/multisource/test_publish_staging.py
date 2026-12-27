from __future__ import annotations

import os
from pathlib import Path

import pytest

from dataflow_core.exceptions import StorageError
from dataflow_core.multisource import runner


def test_publish_staged_directory_falls_back_when_directory_replace_is_denied(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    stage_dir = tmp_path / ".dataflow" / "staging" / "run-staging"
    final_dir = tmp_path / "runs" / "pipeline" / "run-001"
    (stage_dir / "metadata").mkdir(parents=True)
    (stage_dir / "metadata" / "run.json").write_text('{"status":"SUCCEEDED"}', encoding="utf-8")

    def deny_replace(source: os.PathLike[str] | str, destination: os.PathLike[str] | str) -> None:
        raise PermissionError("simulated Windows directory rename denial")

    monkeypatch.setattr(runner.os, "replace", deny_replace)

    runner._publish_staged_directory(stage_dir, final_dir)

    assert (final_dir / "metadata" / "run.json").read_text(encoding="utf-8") == '{"status":"SUCCEEDED"}'
    assert not stage_dir.exists()


def test_publish_staged_directory_does_not_overwrite_existing_run(tmp_path: Path) -> None:
    stage_dir = tmp_path / "stage"
    final_dir = tmp_path / "final"
    stage_dir.mkdir()
    final_dir.mkdir()
    (final_dir / "keep.txt").write_text("keep", encoding="utf-8")

    with pytest.raises(StorageError, match="Refusing to overwrite"):
        runner._publish_staged_directory(stage_dir, final_dir)

    assert (final_dir / "keep.txt").read_text(encoding="utf-8") == "keep"
    assert stage_dir.exists()
