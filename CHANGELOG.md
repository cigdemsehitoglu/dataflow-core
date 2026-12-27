# Changelog

## [0.2.1] - 2026-12-27

### Fixed
- Added a Windows-safe fallback for publishing staged multi-source run directories when `os.replace` is denied by a transient filesystem lock or directory permission constraint.
- Added a regression test for the copy-based publication fallback.

All notable project changes are documented here.

## [0.1.0] - 2026-12-26

### Added
- Initial Python package and command-line interface.
- Local CSV, JSON, and JSONL ingestion.
- Optional XLSX and Parquet support.
- Configurable mappings and row-level validation.
- Bronze snapshots, accepted outputs, quarantine records, manifests, checksums, and atomic run publication.
- Synthetic pharmaceutical sales example and initial architecture documentation.


## [0.1.1] - 2026-12-26

### Fixed
- Detect unique-key conflicts across the full input before row-level validation.
- Quarantine every row in a duplicated business-key group, including an otherwise valid row when another occurrence fails a different validation rule.
- Define `duplicate_rows` as the number of input rows belonging to duplicated unique-key groups.

## [0.2.0] - 2026-12-27

### Added
- Multi-source pipeline configuration with independent source contracts and mappings.
- Pharmaceutical Product Master identifier resolution across source-specific identifier columns.
- Sales and inventory integration with a canonical `product_id`.
- Configurable workspace/market currency allow-lists and global/product-specific quantity-to-base-unit conversion factors.
- Per-source Bronze, Silver, Quarantine, metadata, and schema snapshots.
- Content-addressed schema registry snapshots for observed source contracts.
- Source-level fingerprinting and dependency-aware selective reprocessing.
- Product catalog, product sales summary, inventory summary, and integrated product data products.
- Reconciliation controls for every source and integrated product output.
- Parquet/CSV data product export and transactional SQLite publishing.
- Read-only SQLite source connector, transactional SQLite data-product publisher, and multi-source CLI commands.
- End-to-end tests for multi-source integration, selective reprocessing, and SQLite output.

### Changed
- Version bumped to 0.2.0.
- Multi-source processing retains the v0.1 single-source CLI and configuration contract.
- Currency totals are grouped by currency and are never added across currencies.

### Limitations
- SQL Server, PostgreSQL, REST vendor APIs, FHIR, SFTP, CDC, and distributed execution remain future connector implementations.
- Parquet support requires the optional `parquet` extra.
- The local runner materializes source rows in memory and is intended for controlled workloads, not unbounded enterprise-scale ingestion.
