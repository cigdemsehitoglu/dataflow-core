"""Row-level schema and business-rule validation."""

from __future__ import annotations

import math
import re
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any

from dataflow_core.config import DataContract


@dataclass(slots=True)
class ValidationReport:
    """Accepted and rejected records with reconciliation counts.

    ``duplicate_rows`` counts every input row that belongs to a duplicated
    unique-key group, not only the later occurrences.
    """

    accepted: list[dict[str, Any]]
    rejected: list[dict[str, Any]]
    input_rows: int
    duplicate_rows: int

    @property
    def accepted_rows(self) -> int:
        return len(self.accepted)

    @property
    def rejected_rows(self) -> int:
        return len(self.rejected)


def validate_records(
    records: list[dict[str, Any]],
    columns: list[str],
    contract: DataContract,
    pre_validation_errors: dict[int, list[dict[str, Any]]] | None = None,
) -> tuple[ValidationReport, list[str]]:
    """Map validation contract rules onto records and quarantine invalid rows."""

    declared_columns = set(contract.allowed_columns)
    if not declared_columns:
        declared_columns = (
            set(contract.required_columns)
            | set(contract.non_nullable_columns)
            | set(contract.field_types)
            | set(contract.column_rules)
            | set(contract.unique_by)
        )
    required_presence = (
        set(contract.required_columns)
        | set(contract.non_nullable_columns)
        | set(contract.field_types)
        | set(contract.column_rules)
        | set(contract.unique_by)
    )
    missing = sorted(required_presence - set(columns))
    if missing:
        raise ValueError(f"Contract columns are missing after mapping: {', '.join(missing)}")
    if not contract.allow_unknown_columns:
        unknown = sorted(set(columns) - declared_columns)
        if unknown:
            raise ValueError(f"Unknown columns are not allowed by the contract: {', '.join(unknown)}")
    accepted: list[dict[str, Any]] = []
    rejected: list[dict[str, Any]] = []
    # Detect duplicate business keys across the complete input before validating
    # individual rows. Otherwise, an invalid first occurrence could be ignored
    # and a later conflicting record could incorrectly be accepted.
    key_counts: dict[tuple[str, ...], int] = {}
    row_keys: list[tuple[str, ...] | None] = []
    for original in records:
        key = _build_unique_key(original, contract) if contract.unique_by else None
        row_keys.append(key)
        if key is not None:
            key_counts[key] = key_counts.get(key, 0) + 1

    duplicate_rows = sum(1 for key in row_keys if key is not None and key_counts[key] > 1)

    for row_number, original in enumerate(records, start=1):
        row = dict(original)
        errors: list[dict[str, Any]] = list((pre_validation_errors or {}).get(row_number, []))

        for column in contract.non_nullable_columns:
            if column not in row or _is_empty(row.get(column)):
                errors.append(_error("NULL_NOT_ALLOWED", column, "A non-null value is required"))

        for column, target_type in contract.field_types.items():
            if column not in row:
                continue
            value = row[column]
            if _is_empty(value):
                if column in contract.non_nullable_columns:
                    continue
                row[column] = None
                continue
            try:
                row[column] = _coerce(value, target_type)
            except (ValueError, TypeError, OverflowError) as exc:
                errors.append(_error("TYPE_CONVERSION_FAILED", column, str(exc)))

        for column, rule in contract.column_rules.items():
            if column not in row or row[column] is None:
                continue
            value = row[column]
            if rule.allowed_values is not None and value not in rule.allowed_values:
                errors.append(_error("VALUE_NOT_ALLOWED", column, f"Value {value!r} is not in allowed_values"))
            if rule.min_value is not None:
                try:
                    if float(value) < rule.min_value:
                        errors.append(_error("VALUE_BELOW_MINIMUM", column, f"Value is below {rule.min_value}"))
                except (TypeError, ValueError):
                    errors.append(_error("RULE_NOT_APPLICABLE", column, "Minimum rule requires a numeric value"))
            if rule.max_value is not None:
                try:
                    if float(value) > rule.max_value:
                        errors.append(_error("VALUE_ABOVE_MAXIMUM", column, f"Value is above {rule.max_value}"))
                except (TypeError, ValueError):
                    errors.append(_error("RULE_NOT_APPLICABLE", column, "Maximum rule requires a numeric value"))
            if rule.regex is not None and not re.fullmatch(rule.regex, str(value)):
                errors.append(_error("REGEX_MISMATCH", column, "Value does not match the configured pattern"))

        if contract.unique_by:
            if any(row.get(column) is None or _is_empty(row.get(column)) for column in contract.unique_by):
                errors.append(_error("UNIQUE_KEY_NULL", None, "Unique key values cannot be null or empty"))
            else:
                key = row_keys[row_number - 1]
                if key is not None and key_counts.get(key, 0) > 1:
                    errors.append(_error(
                        "DUPLICATE_KEY",
                        None,
                        "This unique key occurs more than once in the input; all conflicting rows are quarantined",
                    ))

        if errors:
            rejected.append({
                "_dataflow_row_number": row_number,
                "_dataflow_errors": errors,
                "record": row,
            })
        else:
            accepted.append(row)

    report = ValidationReport(accepted, rejected, len(records), duplicate_rows)
    if report.accepted_rows + report.rejected_rows != report.input_rows:
        raise RuntimeError("Reconciliation invariant failed: accepted + rejected must equal input")
    return report, columns


def _coerce(value: Any, target_type: str) -> Any:
    if target_type == "string":
        return str(value)
    if target_type == "integer":
        if isinstance(value, bool):
            raise ValueError("Boolean values are not valid integers")
        number = float(value)
        if not number.is_integer():
            raise ValueError("Value is not a whole number")
        return int(number)
    if target_type == "float":
        number = float(value)
        if not math.isfinite(number):
            raise ValueError("Value must be finite")
        return number
    if target_type == "boolean":
        if isinstance(value, bool):
            return value
        normalized = str(value).strip().lower()
        if normalized in {"true", "1", "yes", "y"}:
            return True
        if normalized in {"false", "0", "no", "n"}:
            return False
        raise ValueError("Expected true/false, 1/0, yes/no, or y/n")
    if target_type == "date":
        if isinstance(value, datetime):
            return value.date().isoformat()
        if isinstance(value, date):
            return value.isoformat()
        return date.fromisoformat(str(value).strip()[:10]).isoformat()
    if target_type == "datetime":
        if isinstance(value, datetime):
            return value.isoformat()
        parsed = datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
        return parsed.isoformat()
    raise ValueError(f"Unsupported target type: {target_type}")


def _build_unique_key(record: dict[str, Any], contract: DataContract) -> tuple[str, ...] | None:
    """Build a normalized business key without depending on other field validity."""

    values: list[str] = []
    for column in contract.unique_by:
        value = record.get(column)
        if _is_empty(value):
            return None
        target_type = contract.field_types.get(column)
        if target_type is not None:
            try:
                value = _coerce(value, target_type)
            except (ValueError, TypeError, OverflowError):
                # Keep the raw value in the key so malformed duplicates are still
                # visible to the uniqueness check. The row-level validator will
                # report the corresponding type-conversion error separately.
                pass
        values.append(_canonical_key(value))
    return tuple(values)


def _canonical_key(value: Any) -> str:
    return str(value).strip() if value is not None else "<NULL>"


def _is_empty(value: Any) -> bool:
    return value is None or (isinstance(value, str) and value.strip() == "")


def _error(code: str, column: str | None, message: str) -> dict[str, Any]:
    return {"code": code, "column": column, "message": message}
