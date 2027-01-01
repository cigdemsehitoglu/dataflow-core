"""Configuration models for multi-source data integration pipelines."""

from __future__ import annotations

import math
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator

from dataflow_core.config import DataContract
from dataflow_core.exceptions import ConfigurationError
from dataflow_core.utils.yaml import safe_load_unique


class ProductMatchRule(BaseModel):
    """Map one source identifier to a canonical product-master identifier field."""

    model_config = ConfigDict(extra="forbid")

    source_column: str
    master_column: str

    @model_validator(mode="after")
    def validate_columns(self) -> ProductMatchRule:
        if not self.source_column.strip():
            raise ValueError("source_column cannot be empty")
        if not self.master_column.strip():
            raise ValueError("master_column cannot be empty")
        return self


class SourceConfig(BaseModel):
    """One independently ingested dataset in a multi-source pipeline."""

    model_config = ConfigDict(extra="forbid")

    source_id: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]*$")
    dataset_id: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]*$")
    domain: Literal["product_master", "sales", "inventory"]
    path: Path
    format: Literal["auto", "csv", "json", "jsonl", "xlsx", "parquet", "sqlite"] = "auto"
    sheet_name: str | None = None
    json_records_key: str | None = None
    table_name: str | None = None
    csv_delimiter: str = ","
    column_mapping: dict[str, str] = Field(default_factory=dict)
    keep_unmapped_columns: bool = False
    transformations: dict[str, list[Literal["trim", "lowercase", "uppercase", "null_if_empty"]]] = (
        Field(default_factory=dict)
    )
    contract: DataContract
    depends_on: list[str] = Field(default_factory=list)
    product_match_rules: list[ProductMatchRule] = Field(default_factory=list)

    @model_validator(mode="after")
    def validate_source(self) -> SourceConfig:
        if len(self.csv_delimiter) != 1:
            raise ValueError("csv_delimiter must be exactly one character")
        if self.format == "sqlite" and not self.table_name:
            raise ValueError("SQLite sources require table_name")
        if self.format != "sqlite" and self.table_name is not None:
            raise ValueError("table_name is only valid for SQLite sources")
        targets = list(self.column_mapping.values())
        if len(targets) != len(set(targets)):
            raise ValueError("column_mapping cannot map multiple source columns to one target")
        if self.domain == "product_master" and self.product_match_rules:
            raise ValueError("product_master sources cannot define product_match_rules")
        if self.domain != "product_master" and not self.product_match_rules:
            raise ValueError("Non-master sources must define at least one product_match_rule")
        if len(self.depends_on) != len(set(self.depends_on)):
            raise ValueError("depends_on cannot contain duplicate source identifiers")
        return self


class ProductMasterConfig(BaseModel):
    """Canonical product identity configuration."""

    model_config = ConfigDict(extra="forbid")

    master_source_id: str
    canonical_id_column: str = "product_id"
    identifier_columns: list[str] = Field(
        default_factory=lambda: ["product_code", "ndc", "rxnorm_code"]
    )
    normalize_identifiers: Literal["trim_upper", "trim_casefold", "exact"] = "trim_upper"

    @model_validator(mode="after")
    def validate_identifiers(self) -> ProductMasterConfig:
        if not self.canonical_id_column.strip():
            raise ValueError("canonical_id_column cannot be empty")
        if len(self.identifier_columns) != len(set(self.identifier_columns)):
            raise ValueError("identifier_columns cannot contain duplicates")
        if any(not column.strip() for column in self.identifier_columns):
            raise ValueError("identifier_columns cannot contain empty values")
        if self.canonical_id_column in self.identifier_columns:
            raise ValueError("canonical_id_column must not be repeated in identifier_columns")
        return self


class CurrencyPolicy(BaseModel):
    """Company/market-specific currency validation policy; no currency list is hard-coded."""

    model_config = ConfigDict(extra="forbid")

    column: str = "currency"
    allowed_codes: list[str] = Field(min_length=1)
    market_column: str | None = None
    allowed_codes_by_market: dict[str, list[str]] = Field(default_factory=dict)
    uppercase: bool = True

    @model_validator(mode="after")
    def validate_currency_codes(self) -> CurrencyPolicy:
        all_codes = list(self.allowed_codes) + [
            code for values in self.allowed_codes_by_market.values() for code in values
        ]
        if any(len(code.strip()) != 3 or not code.strip().isalpha() for code in all_codes):
            raise ValueError("Currency codes must be three-letter alphabetic codes")
        if self.market_column is None and self.allowed_codes_by_market:
            raise ValueError("market_column is required when allowed_codes_by_market is configured")
        return self


class QuantityPolicy(BaseModel):
    """Convert source quantities into a configured canonical unit."""

    model_config = ConfigDict(extra="forbid")

    applies_to: list[str] = Field(default_factory=lambda: ["sales", "inventory"])
    value_column: str = "quantity"
    unit_column: str = "quantity_uom"
    output_value_column: str = "quantity_base"
    output_unit_column: str = "base_uom"
    base_unit: str
    conversions: dict[str, float]
    product_overrides: dict[str, dict[str, float]] = Field(default_factory=dict)

    @model_validator(mode="after")
    def validate_conversions(self) -> QuantityPolicy:
        if self.base_unit not in self.conversions:
            raise ValueError("conversions must include the configured base_unit")
        if self.conversions[self.base_unit] != 1:
            raise ValueError("The base_unit conversion factor must equal 1")
        all_factors = list(self.conversions.values()) + [
            factor for values in self.product_overrides.values() for factor in values.values()
        ]
        if any(not math.isfinite(factor) or factor <= 0 for factor in all_factors):
            raise ValueError("All unit conversion factors must be finite and greater than zero")
        for product_id, values in self.product_overrides.items():
            if not product_id.strip():
                raise ValueError("Product-specific conversion keys cannot be empty")
            if self.base_unit in values and values[self.base_unit] != 1:
                raise ValueError("Product-specific base unit conversion factors must equal 1")
        return self


class DatabaseExportConfig(BaseModel):
    """Database delivery configuration for the local MVP."""

    model_config = ConfigDict(extra="forbid")

    enabled: bool = True
    kind: Literal["sqlite"] = "sqlite"
    path: Path = Path("dataflow_products.sqlite")
    table_prefix: str = "df_"

    @model_validator(mode="after")
    def validate_prefix(self) -> DatabaseExportConfig:
        if not self.table_prefix.replace("_", "").isalnum():
            raise ValueError("table_prefix may contain only letters, digits, and underscores")
        return self


def _default_export_formats() -> list[Literal["csv", "parquet"]]:
    return ["parquet"]


class ExportConfig(BaseModel):
    """Output formats and database publishing settings."""

    model_config = ConfigDict(extra="forbid")

    formats: list[Literal["csv", "parquet"]] = Field(default_factory=_default_export_formats)
    database: DatabaseExportConfig = Field(default_factory=DatabaseExportConfig)


class MultiSourcePipelineConfig(BaseModel):
    """A pipeline that ingests, validates, links, and integrates multiple sources."""

    model_config = ConfigDict(extra="forbid")

    pipeline_id: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]*$")
    pipeline_version: str = "2.0.0"
    output_dir: Path
    sources: list[SourceConfig] = Field(min_length=2)
    product_master: ProductMasterConfig
    currency_policy: CurrencyPolicy
    quantity_policy: QuantityPolicy
    exports: ExportConfig = Field(default_factory=ExportConfig)

    @model_validator(mode="after")
    def validate_graph(self) -> MultiSourcePipelineConfig:
        ids = [source.source_id for source in self.sources]
        if len(ids) != len(set(ids)):
            raise ValueError("source_id values must be unique")
        source_map = {source.source_id: source for source in self.sources}
        if self.product_master.master_source_id not in source_map:
            raise ValueError("product_master.master_source_id must reference a configured source")
        master = source_map[self.product_master.master_source_id]
        if master.domain != "product_master":
            raise ValueError("The configured master source must have domain='product_master'")
        master_targets = set(master.column_mapping.values())
        if master.keep_unmapped_columns:
            master_targets.update(master.column_mapping.keys())
        if self.product_master.canonical_id_column not in master.contract.required_columns:
            raise ValueError("Product master contract must require the canonical product ID column")
        if self.product_master.canonical_id_column not in master.contract.non_nullable_columns:
            raise ValueError("Product master canonical product ID must be non-nullable")
        if self.product_master.canonical_id_column not in master.contract.unique_by:
            raise ValueError(
                "Product master contract must enforce uniqueness on the canonical product ID"
            )
        missing_identifiers = sorted(set(self.product_master.identifier_columns) - master_targets)
        if missing_identifiers:
            raise ValueError(
                f"Product master does not map configured identifier columns: {missing_identifiers}"
            )
        for source in self.sources:
            missing = sorted(set(source.depends_on) - set(ids))
            if missing:
                raise ValueError(
                    f"Source {source.source_id!r} depends on unknown sources: {missing}"
                )
            if source.source_id in source.depends_on:
                raise ValueError(f"Source {source.source_id!r} cannot depend on itself")
            if source.source_id != master.source_id and master.source_id not in source.depends_on:
                raise ValueError(
                    f"Source {source.source_id!r} must depend on the product master source "
                    f"{master.source_id!r} so master-data changes trigger reprocessing"
                )
            mapped_columns = set(source.column_mapping.values())
            if source.domain != "product_master":
                if self.product_master.canonical_id_column not in source.contract.required_columns:
                    raise ValueError(
                        f"Source {source.source_id!r} contract must require the canonical product ID "
                        f"{self.product_master.canonical_id_column!r}"
                    )
                if (
                    self.product_master.canonical_id_column
                    not in source.contract.non_nullable_columns
                ):
                    raise ValueError(
                        f"Source {source.source_id!r} contract must make the canonical product ID non-nullable"
                    )
            if source.domain in self.quantity_policy.applies_to:
                mapped = set(source.column_mapping.values())
                if {self.quantity_policy.value_column, self.quantity_policy.unit_column}.issubset(
                    mapped
                ):
                    required_generated = {
                        self.quantity_policy.output_value_column,
                        self.quantity_policy.output_unit_column,
                    }
                    if not required_generated.issubset(set(source.contract.allowed_columns)):
                        raise ValueError(
                            f"Source {source.source_id!r} contract must allow generated quantity columns "
                            f"{sorted(required_generated)}"
                        )
            for rule in source.product_match_rules:
                if rule.source_column not in mapped_columns and not source.keep_unmapped_columns:
                    raise ValueError(
                        f"Product match source column {rule.source_column!r} is not produced by mapping "
                        f"for source {source.source_id!r}"
                    )
        _validate_acyclic(source_map)
        if not self.exports.formats and not self.exports.database.enabled:
            raise ValueError("At least one output format or database export must be enabled")
        return self


def _validate_acyclic(source_map: dict[str, SourceConfig]) -> None:
    visiting: set[str] = set()
    visited: set[str] = set()

    def visit(source_id: str) -> None:
        if source_id in visiting:
            raise ValueError(f"Dependency cycle detected at source {source_id!r}")
        if source_id in visited:
            return
        visiting.add(source_id)
        for dependency in source_map[source_id].depends_on:
            visit(dependency)
        visiting.remove(source_id)
        visited.add(source_id)

    for source_id in source_map:
        visit(source_id)


def load_multi_source_config(path: str | Path) -> MultiSourcePipelineConfig:
    """Load a multi-source pipeline and resolve paths relative to the YAML file."""

    config_path = Path(path).expanduser().resolve()
    if not config_path.is_file():
        raise ConfigurationError(f"Configuration file does not exist: {config_path}")
    try:
        payload: Any = safe_load_unique(config_path.read_text(encoding="utf-8"))
        if not isinstance(payload, dict):
            raise ConfigurationError("Multi-source pipeline configuration must be a YAML mapping")
        for source in payload.get("sources", []):
            source_path = Path(source["path"]).expanduser()
            if not source_path.is_absolute():
                source["path"] = (config_path.parent / source_path).resolve()
        output_path = Path(payload["output_dir"]).expanduser()
        if not output_path.is_absolute():
            payload["output_dir"] = (config_path.parent / output_path).resolve()
        database = payload.get("exports", {}).get("database", {})
        if database.get("enabled", True):
            database_path = Path(database.get("path", "dataflow_products.sqlite")).expanduser()
            if not database_path.is_absolute():
                database["path"] = (config_path.parent / database_path).resolve()
        return MultiSourcePipelineConfig.model_validate(payload)
    except (KeyError, TypeError, ValueError, yaml.YAMLError) as exc:
        if isinstance(exc, ConfigurationError):
            raise
        raise ConfigurationError(f"Invalid multi-source pipeline configuration: {exc}") from exc
