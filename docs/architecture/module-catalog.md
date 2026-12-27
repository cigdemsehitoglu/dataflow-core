# Module Catalog

## Universal core modules

| Module | Responsibility | Initial state |
|---|---|---|
| Connector Registry | Register connector implementations | Implemented for local files and SQLite |
| Ingestion | Read source resources | Implemented for CSV/JSON/JSONL; optional XLSX/Parquet; read-only SQLite tables |
| Schema Registry | Store content-addressed observed schema and contract snapshots | Initial multi-source implementation; compatibility policies planned |
| Mapping | Rename and select source fields | Initial implementation; independent mapping per source |
| Validation | Structural and row-level rules | Initial implementation; source-specific contracts and pre-validation domain checks |
| Transformation | Explicit field transformations | Initial implementation; configured currency and unit standardization |
| Incremental | Detect unchanged source by checksum, source config, dependencies, and pipeline version | Initial single-source and dependency-aware multi-source implementation |
| Storage | Bronze snapshot, accepted output, quarantine | Initial implementation |
| Manifest | Record successful runs | Initial local JSON implementation |
| Reconciliation | Enforce accepted + rejected = input and verify product references | Initial source and product mart reconciliation |
| Lineage | Track full source-to-consumer graph | Planned |
| Metadata Catalog | Searchable dataset and field metadata | Planned |
| Observability | Metrics, traces, alerts, SLOs | Planned |
| Governance | Ownership, classification, policy enforcement | Planned |
| Security | Identity, permissions, isolation, secrets | Planned |
| Publishing | Databases, APIs, warehouses, event delivery | CSV/Parquet files and SQLite database implemented; server databases/APIs planned |

## Connector platform

Connector implementations are grouped by protocol or product family. Each connector should expose capabilities, configuration schema, resource discovery, schema discovery, extraction, checkpoint behavior, health checks, and typed error translation.

## Pharmaceutical domain extension

The pharmaceutical pack owns canonical data contracts and business semantics for commercial, manufacturing, supply chain, clinical, safety, patient/RWE, quality/regulatory, finance, and external intelligence data. Domain code must not be imported by the universal core.

The v0.2.0 implementation includes an initial Product Master, identifier crosswalk, Sales Transactions, Inventory Snapshot, market currency policy, product-specific quantity conversions, and product-level integrated data products. Full enterprise MDM governance, survivorship, review workflows, and licensed terminology integration remain planned.

## Application layer

DataFlow Studio manages platform configuration and operations. PharmaPulse consumes curated pharmaceutical data products and owns forecasting and decision logic.
