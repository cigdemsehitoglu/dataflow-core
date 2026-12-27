from pathlib import Path

from dataflow_core.utils.hashing import sha256_file


def test_sha256_file_is_deterministic(tmp_path: Path) -> None:
    target = tmp_path / "sample.txt"
    target.write_text("dataflow", encoding="utf-8")
    assert sha256_file(target) == sha256_file(target)
