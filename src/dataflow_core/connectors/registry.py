"""Connector registry and default registrations."""

from __future__ import annotations

from dataflow_core.connectors.base import BaseConnector
from dataflow_core.connectors.database import SQLiteConnector
from dataflow_core.connectors.files import LocalFileConnector
from dataflow_core.exceptions import ConnectorError


class ConnectorRegistry:
    """Resolve connector implementations by stable connector identifier."""

    def __init__(self) -> None:
        self._connectors: dict[str, BaseConnector] = {}

    def register(self, connector_id: str, connector: BaseConnector) -> None:
        if not connector_id.strip():
            raise ValueError("connector_id cannot be empty")
        if connector_id in self._connectors:
            raise ValueError(f"Connector already registered: {connector_id}")
        self._connectors[connector_id] = connector

    def get(self, connector_id: str) -> BaseConnector:
        try:
            return self._connectors[connector_id]
        except KeyError as exc:
            raise ConnectorError(f"Connector is not registered: {connector_id}") from exc

    def list_connectors(self) -> list[str]:
        return sorted(self._connectors)


def default_registry() -> ConnectorRegistry:
    registry = ConnectorRegistry()
    registry.register("file.local", LocalFileConnector())
    registry.register("database.sqlite", SQLiteConnector())
    return registry
