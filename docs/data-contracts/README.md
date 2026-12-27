# Data Contracts

A data contract defines the structure, meaning, quality expectations, ownership, and compatibility rules for a dataset.

## Contract components

1. Identity: dataset, domain, owner, purpose, and version.
2. Schema: field names, data types, nullability, and descriptions.
3. Semantics: units, currencies, time zones, code systems, and business definitions.
4. Quality: required fields, uniqueness, ranges, allowed values, and cross-field rules.
5. Privacy: classification, permitted use, masking, and retention requirements.
6. Lineage: source systems, extraction method, transformations, and consumers.
7. Compatibility: backward-compatible and breaking-change policy.

The current MVP implements a subset of structural and row-level quality rules. Ownership, privacy classification, semantic versioning, and cross-field constraints are documented design targets.
