"""Validated pipeline configuration models and YAML loading."""

from __future__ import annotations

import math
import re
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from dataflow_core.exceptions import ConfigurationError
from dataflow_core.utils.yaml import safe_load_unique


class ColumnRule(BaseModel):
    """Optional value-level constraints for one target column."""

    model_config = ConfigDict(extra="forbid")

    min_value: float | None = None
    max_value: float | None = None
    allowed_values: list[str | int | float | bool] | None = None
    regex: str | None = None

    @field_validator("regex")
    @classmethod
    def validate_regex(cls, value: str | None) -> str | None:
        if value is not None:
            try:
                re.compile(value)
            except re.error as exc:
                raise ValueError(f"Invalid regular expression: {exc}") from exc
        return value

    @model_validator(mode="after")
    def validate_range(self) -> ColumnRule:
        for field_name, value in (("min_value", self.min_value), ("max_value", self.max_value)):
            if value is not None and not math.isfinite(value):
                raise ValueError(f"{field_name} must be a finite number")
        if self.min_value is not None and self.max_value is not None:
            if self.min_value > self.max_value:
                raise ValueError("min_value cannot be greater than max_value")
        return self


class DataContract(BaseModel):
    """Target data contract applied after source-to-target mapping."""

    model_config = ConfigDict(extra="forbid")

    required_columns: list[str] = Field(default_factory=list)
    allowed_columns: list[str] = Field(default_factory=list)
    non_nullable_columns: list[str] = Field(default_factory=list)
    field_types: dict[str, Literal["string", "integer", "float", "boolean", "date", "datetime"]] = (
        Field(default_factory=dict)
    )
    column_rules: dict[str, ColumnRule] = Field(default_factory=dict)
    unique_by: list[str] = Field(default_factory=list)
    allow_unknown_columns: bool = True


class PipelineConfig(BaseModel):
    """Complete configuration for one local-file ingestion pipeline."""

    model_config = ConfigDict(extra="forbid")

    pipeline_id: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]*$")
    pipeline_version: str = "1.0.0"
    source_id: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]*$")
    dataset_id: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]*$")
    input_path: Path
    input_format: Literal["auto", "csv", "json", "jsonl", "xlsx", "parquet"] = "auto"
    sheet_name: str | None = None
    json_records_key: str | None = None
    csv_delimiter: str = ","
    output_dir: Path
    output_format: Literal["csv", "jsonl", "parquet"] = "parquet"
    column_mapping: dict[str, str] = Field(default_factory=dict)
    keep_unmapped_columns: bool = True
    transformations: dict[str, list[Literal["trim", "lowercase", "uppercase", "null_if_empty"]]] = (
        Field(default_factory=dict)
    )
    contract: DataContract = Field(default_factory=DataContract)

    @field_validator("csv_delimiter")
    @classmethod
    def validate_delimiter(cls, value: str) -> str:
        if len(value) != 1:
            raise ValueError("csv_delimiter must be exactly one character")
        return value

    @model_validator(mode="after")
    def validate_mapping(self) -> PipelineConfig:
        targets = list(self.column_mapping.values())
        if len(targets) != len(set(targets)):
            raise ValueError("column_mapping cannot map multiple source columns to one target")
        for column, operations in self.transformations.items():
            if not column.strip():
                raise ValueError("transformation target columns cannot be empty")
            if not operations:
                raise ValueError(f"transformations for {column!r} cannot be empty")
        return self


def load_pipeline_config(path: str | Path) -> PipelineConfig:
    """Load YAML configuration and resolve relative paths from the config directory."""

    config_path = Path(path).expanduser().resolve()
    if not config_path.is_file():
        raise ConfigurationError(f"Configuration file does not exist: {config_path}")
    try:
        raw: Any = safe_load_unique(config_path.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            raise ConfigurationError("Pipeline configuration must be a YAML mapping")
        for key in ("input_path", "output_dir"):
            value = Path(raw[key]).expanduser()
            if not value.is_absolute():
                raw[key] = (config_path.parent / value).resolve()
        return PipelineConfig.model_validate(raw)
    except (KeyError, TypeError, ValueError, yaml.YAMLError) as exc:
        if isinstance(exc, ConfigurationError):
            raise
        raise ConfigurationError(f"Invalid pipeline configuration: {exc}") from exc
