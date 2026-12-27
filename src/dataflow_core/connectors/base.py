"""Connector SDK contracts."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol, runtime_checkable


@dataclass(slots=True)
class ReadResult:
    """Rows and source column metadata returned by a connector."""

    records: list[dict[str, Any]]
    columns: list[str]
    source_format: str
    row_count: int


@runtime_checkable
class BaseConnector(Protocol):
    """Minimal connector contract for the initial SDK."""

    supported_formats: tuple[str, ...]

    def read(self, path: Path, **options: Any) -> ReadResult:
        """Read one resource and return records with source column names."""

    def health_check(self) -> bool:
        """Return whether the connector implementation is operational."""
