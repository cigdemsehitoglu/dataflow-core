"""JSON manifest store for successful pipeline runs."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, cast

from dataflow_core.storage.atomic import atomic_write_json


class ManifestStore:
    """Persist a bounded history of successful runs for one output root."""

    def __init__(self, output_root: Path, history_limit: int = 250) -> None:
        if isinstance(history_limit, bool) or not isinstance(history_limit, int):
            raise TypeError("history_limit must be an integer.")
        if history_limit < 1:
            raise ValueError("history_limit must be at least 1")
        self.path = output_root / ".dataflow" / "manifests" / "runs.json"
        self.history_limit = history_limit

    def _read(self) -> dict[str, Any]:
        if not self.path.exists():
            return {"manifest_version": 1, "runs": []}
        try:
            payload = json.loads(self.path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError) as exc:
            raise RuntimeError(f"Manifest cannot be read: {self.path}: {exc}") from exc
        runs = payload.get("runs") if isinstance(payload, dict) else None
        if (
            not isinstance(payload, dict)
            or not isinstance(runs, list)
            or not all(isinstance(run, dict) for run in runs)
        ):
            raise RuntimeError(f"Manifest has an invalid structure: {self.path}")
        return cast(dict[str, Any], payload)

    def find_success(
        self, source_sha256: str, pipeline_id: str, dataset_id: str, pipeline_version: str
    ) -> dict[str, Any] | None:
        for entry in reversed(self._read()["runs"]):
            if (
                entry.get("status") == "SUCCEEDED"
                and entry.get("source_sha256") == source_sha256
                and entry.get("pipeline_id") == pipeline_id
                and entry.get("dataset_id") == dataset_id
                and entry.get("pipeline_version") == pipeline_version
            ):
                return cast(dict[str, Any], entry)
        return None

    def add_success(self, entry: dict[str, Any]) -> None:
        payload = self._read()
        runs = payload["runs"]
        runs.append(entry)
        payload["runs"] = runs[-self.history_limit :]
        atomic_write_json(self.path, payload)
