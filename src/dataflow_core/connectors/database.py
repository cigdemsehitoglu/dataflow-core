"""Read-only SQLite source connector for local database integration."""

from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any

from dataflow_core.connectors.base import ReadResult
from dataflow_core.exceptions import ConnectorError


class SQLiteConnector:
    """Extract rows from a named SQLite table without mutating the source database."""

    supported_formats: tuple[str, ...] = ("sqlite",)

    def read(self, path: Path, *, table_name: str | None = None, **_: Any) -> ReadResult:
        database_path = Path(path).expanduser().resolve()
        if not database_path.is_file():
            raise ConnectorError(f"SQLite database does not exist: {database_path}")
        if not table_name:
            raise ConnectorError("SQLite extraction requires table_name")
        if not table_name.replace("_", "").isalnum():
            raise ConnectorError("SQLite table_name may contain only letters, digits, and underscores")
        try:
            uri = f"file:{database_path.as_posix()}?mode=ro"
            with sqlite3.connect(uri, uri=True) as connection:
                connection.row_factory = sqlite3.Row
                exists = connection.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table_name,)
                ).fetchone()
                if exists is None:
                    raise ConnectorError(f"SQLite table does not exist: {table_name}")
                cursor = connection.execute(f'SELECT * FROM "{table_name}"')
                columns = [item[0] for item in cursor.description or []]
                records = [dict(row) for row in cursor.fetchall()]
            return ReadResult(records, columns, "sqlite", len(records))
        except ConnectorError:
            raise
        except sqlite3.Error as exc:
            raise ConnectorError(f"Failed to read SQLite table {table_name}: {exc}") from exc

    def health_check(self) -> bool:
        return True
