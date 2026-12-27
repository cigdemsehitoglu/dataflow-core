"""Typed exceptions used across DataFlow Core."""


class DataFlowError(Exception):
    """Base exception for expected DataFlow failures."""


class ConfigurationError(DataFlowError):
    """Raised when a pipeline configuration is invalid."""


class ConnectorError(DataFlowError):
    """Raised when a source connector cannot read its resource."""


class StorageError(DataFlowError):
    """Raised when a storage operation fails."""


class ConcurrentRunError(DataFlowError):
    """Raised when another process holds the dataset lock."""
