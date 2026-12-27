# DataFlow Core

**Universal Enterprise Data Engineering Platform**

<p align="center">
  <a href="https://github.com/cigdemsehitoglu/dataflow-core/actions/workflows/ci.yml">
    <img src="https://github.com/cigdemsehitoglu/dataflow-core/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI">
  </a>
  <img src="https://img.shields.io/badge/Python-3.11%20%7C%203.12%20%7C%203.13-3776AB?logo=python&amp;logoColor=white" alt="Python 3.11 to 3.13">
  <a href="LICENSE">
    <img src="https://img.shields.io/badge/License-MIT-green.svg" alt="MIT License">
  </a>
</p>

![DataFlow Core architecture overview](docs/assets/dataflow-core-banner.png)

DataFlow Core is a modular, connector-based foundation for ingesting, profiling, validating, standardizing, transforming, and publishing data from heterogeneous enterprise sources. The platform separates technical connectivity from industry-specific meaning so the same processing engine can support pharmaceutical, healthcare, retail, financial, logistics, and other data domains.

> **Project status:** Alpha / v0.2.1 multi-source foundation. This repository contains a working local-file and SQLite integration pipeline with pharmaceutical Product Master, Sales, and Inventory examples. It is not a production-ready enterprise platform and does not claim regulatory certification or universal vendor-system compatibility.

## Product principles

1. **Connector and domain separation.** Connectors know how to communicate with a source. Domain packs know what the data means.
2. **Configuration before custom code.** Common pipelines should be defined through versioned configuration; custom Python extensions remain available for complex logic.
3. **Preserve source evidence.** Original inputs, source metadata, checksums, schema versions, and processing records must remain traceable.
4. **Fail visibly and recover safely.** Invalid records are quarantined with actionable reasons. Failed runs must not publish partial outputs.
5. **Idempotent processing.** Reprocessing an unchanged source with the same pipeline version should not create duplicate published results.
6. **Governance by design.** Tenant isolation, access control, secrets management, audit, privacy, lineage, and retention are platform concerns, not optional afterthoughts.
7. **Standards are versioned contracts.** FHIR, CDISC, ICH, MedDRA, RxNorm, ATC, and other standards must be supported through explicit versions and profiles.

## Current implementation

The initial foundation provides:

- A Python package and command-line interface for single-source and multi-source pipelines.
- CSV, JSON, and JSONL local-file ingestion using the Python standard library.
- Optional XLSX ingestion through `openpyxl` and Parquet ingestion/output through `pyarrow`.
- Read-only SQLite table ingestion and transactional SQLite data-product publishing.
- Independent source-to-target mappings and data contracts for multi-source pipelines.
- Configurable data types, required fields, nullability, allowed values, ranges, regular-expression checks, and duplicate-key checks that quarantine every row in a conflicting business-key group.
- Basic row-level quarantine with structured validation errors and duplicate detection across all input rows.
- Bronze source snapshots, accepted outputs, source-specific quarantine, run metadata, SHA-256 checksums, manifests, and dataset-level process locks.
- Product Master identifier crosswalk and unambiguous product matching for sales and inventory.
- Configurable market currency allow-lists and global/product-specific quantity conversion factors.
- Content-addressed schema snapshots and dependency-aware source-level reprocessing.
- Product catalog, product sales summary, inventory summary, and integrated product data products.
- Source reconciliation, CSV/Parquet exports, and SQLite database publishing.
- Unit, integration, and multi-source tests.

The current local-file implementation is intentionally a foundation, not a claim of high-volume distributed processing. Database CDC, vendor APIs, streaming, multi-tenant service deployment, advanced master-data workflows, and the Studio UI are planned extensions.

## Architecture at a glance

```text
Enterprise Sources
  Files | Databases | REST APIs | FHIR | SFTP | Vendor Systems | Event Streams
          |
          v
Connector Platform
  Connector SDK | Registry | Connection Management | Checkpoints
          |
          v
Universal Core Engine
  Ingestion | Schema Registry | Mapping | Validation | Transformation
  Incremental Processing | Deduplication | Reconciliation | Lineage
          |
          v
Governed Storage
  Landing | Bronze | Silver | Gold | Quarantine | Metadata
          |
          v
Domain Extensions
  Pharmaceutical | Healthcare | Retail | Finance | Logistics | Custom
          |
          v
Data Products & Delivery
  Parquet | Databases | APIs | Warehouses | Analytics Applications
```

Cross-cutting platform services include identity and access management, secrets, encryption, audit, metadata, observability, retention, backup, and tenant isolation.

## Quick start

### 1. Create an environment

Python 3.11 or later is required.

```bash
python -m venv .venv
```

Windows PowerShell:

```powershell
.\.venv\Scripts\Activate.ps1
```

macOS / Linux:

```bash
source .venv/bin/activate
```

### Windows setup script

From PowerShell in the project root:

```powershell
.\scripts\setup_windows.ps1
.\scripts\run_demo.ps1
```

The setup script creates a local virtual environment and installs the development, Excel, and Parquet extras.

### 2. Install the project

Core CSV/JSON support:

```bash
python -m pip install -e ".[dev]"
```

Install optional Excel and Parquet support:

```bash
python -m pip install -e ".[dev,excel,parquet]"
```

### 3. Run the pharmaceutical sales example

```bash
dataflow validate-config examples/pharma_sales/pipeline.yml
dataflow run examples/pharma_sales/pipeline.yml
```

The example uses synthetic data only. Outputs are written under `examples/pharma_sales/output/` by default. Do not place real patient, clinical, safety, or confidential company data in this public repository.

### 4. Run tests

```bash
pytest
```

### 5. Inspect available commands

```bash
dataflow --help
```

## Repository layout

The repository separates the working implementation from planned application and package boundaries. The tree below lists the current top-level structure; README-only placeholders are labelled explicitly.

```text
dataflow-core/
|-- .github/
|   `-- workflows/
|       `-- ci.yml
|-- apps/                         # Planned application boundaries
|   |-- api/README.md             # Planned; not implemented
|   |-- worker/README.md          # Planned; not implemented
|   `-- studio/README.md          # Planned; not implemented
|-- configs/
|   `-- README.md                 # Configuration examples currently live under examples/
|-- docs/
|-- examples/
|   |-- pharma_sales/
|   `-- pharma_multi_source/
|-- infrastructure/
|   `-- local/README.md           # Placeholder; local service stack not implemented
|-- packages/                     # Planned distribution boundaries; README-only placeholders
|   |-- dataflow-core/README.md
|   |-- dataflow-connectors/README.md
|   `-- dataflow-pharma/README.md
|-- scripts/
|   |-- setup_windows.ps1
|   |-- run_demo.ps1
|   `-- run_multi_source_demo.ps1
|-- src/
|   `-- dataflow_core/            # Current installable Python package
|-- tests/
|-- .editorconfig
|-- .env.example
|-- .gitattributes
|-- .gitignore
|-- .python-version
|-- CHANGELOG.md
|-- CONTRIBUTING.md
|-- LICENSE
|-- Makefile
|-- PATCH_NOTES.md
|-- README.md
|-- SECURITY.md
`-- pyproject.toml
```

The current installable Python distribution is built from `src/dataflow_core/`, as configured in `pyproject.toml`. The `apps/` and `packages/` directories document future boundaries; they are not implemented applications or independently installable distributions. The current pipeline examples and their YAML configurations live under `examples/`.

## Key architectural boundaries

### Universal Core

Owns generic execution contracts, ingestion lifecycle, schema handling, mapping, validation, transformations, idempotency, storage publication, run metadata, reconciliation, lineage, and observability primitives.

### Connectors

Own source communication and extraction mechanics: authentication, pagination, rate limits, source discovery, schema discovery, incremental extraction, checkpoints, health checks, and error translation. A connector must not embed pharmaceutical business logic.

### Domain packs

Own domain terminology, canonical data models, data contracts, business rules, identifier crosswalks, and domain-specific transformations. The first planned pack is Pharmaceutical Data.

### Applications

PharmaPulse and other applications consume published data products. Forecasting models and business decision logic belong in those applications, not in the generic ingestion engine.

## Important limitations

- The current MVP processes local files and materializes rows in memory. It is suitable for foundation development and controlled examples, not unbounded datasets.
- Only local files and read-only SQLite tables are implemented as v0.2.0 source connectors. PostgreSQL, SQL Server, REST, FHIR, SFTP, SAP, Veeva, EDC, E2B, and streaming connectors are planned, not implemented integrations.
- A connector requires valid credentials, network access, supported API versions, and appropriate data rights.
- Domain-standard support must be version-pinned and validated against applicable implementation guides. Merely parsing a file does not establish standards conformance.
- Security features in the roadmap do not constitute HIPAA, GDPR, KVKK, GxP, or 21 CFR Part 11 certification or compliance.

## Documentation

- [Architecture](docs/architecture/overview.md)
- [Module catalog](docs/architecture/module-catalog.md)
- [Architecture decisions](docs/architecture/decisions/README.md)
- [Pipeline configuration](docs/user-guide/pipeline-configuration.md)
- [Data contracts](docs/data-contracts/README.md)
- [Connector development](docs/connectors/connector-sdk.md)
- [Pharmaceutical domain model](docs/domain-models/pharmaceutical/overview.md)
- [Security and governance](docs/governance/security-and-governance.md)
- [Data handling rules](docs/security/data-handling.md)
- [Test strategy](docs/testing/test-strategy.md)
- [Roadmap](docs/roadmap.md)
- [Development guide](CONTRIBUTING.md)

## License

This project is licensed under the MIT License. See [LICENSE](LICENSE).

## Multi-source pharmaceutical integration (v0.2.0)

The v0.2.0 release adds a working three-source pharmaceutical integration example:

- Product Master: CSV source with canonical product identifiers and product attributes.
- Sales Transactions: XLSX source with source-specific mapping, validation, currency policy, quantity conversion, and product matching.
- Inventory Snapshot: JSONL source with independent validation, quarantine, quantity conversion, and product matching.

Run the example on Windows:

```powershell
.\.venv\Scripts\python.exe -m dataflow_core validate-multi-config examples/pharma_multi_source/pipeline.yml
.\.venv\Scripts\python.exe -m dataflow_core run-multi examples/pharma_multi_source/pipeline.yml
```

Or run `scripts/run_multi_source_demo.ps1` after installing the project with `.[dev,excel,parquet]`.

### Multi-source processing behavior

1. Each source has its own connector settings, mapping, schema contract, transformations, dependency list, and quarantine.
2. The product master builds canonical identifier indexes from configured master columns. Source records are linked only when identifiers resolve unambiguously.
3. Unknown or ambiguous product identifiers are quarantined; they are never silently assigned to a product.
4. Currency allow-lists and quantity conversion factors are workspace configuration, not hard-coded business rules. Currency amounts remain separated by currency in summary data products.
5. Source files are fingerprinted independently. Unchanged sources reuse their published source outputs. If the product master changes, dependent sales and inventory sources are reprocessed because their product links may have changed.
6. Every source must reconcile: `input_rows = accepted_rows + rejected_rows`.
7. Product-level outputs are published to CSV and Parquet. A SQLite database is published with `df_`-prefixed tables.

### Example outputs

The multi-source example publishes a configured SQLite database at the output root. Each successful run also contains its own immutable run snapshot, source-level evidence, data products, and metadata.

```text
examples/pharma_multi_source/output/
|-- .dataflow/
|   |-- multisource_manifest.json
|   |-- locks/
|   `-- schema_registry/
|-- dataflow_products.sqlite       # Configured database export target
`-- runs/
    `-- pharma.enterprise.multi_source/
        `-- <run_id>/
            |-- sources/
            |   |-- product_master/
            |   |   |-- bronze/
            |   |   |-- silver/
            |   |   |-- quarantine/
            |   |   `-- metadata/
            |   |-- sales_transactions/
            |   `-- inventory_snapshot/
            |       # Each source has its own Bronze, Silver, Quarantine, and Metadata
            |-- gold/
            |   |-- product_catalog.{csv,jsonl,parquet}
            |   |-- product_identifier_crosswalk.{csv,jsonl,parquet}
            |   |-- product_sales_summary.{csv,jsonl,parquet}
            |   |-- product_inventory_summary.{csv,jsonl,parquet}
            |   |-- product_integrated.{csv,jsonl,parquet}
            |   `-- source_reconciliation.csv
            |-- database/
            |   `-- dataflow_products.sqlite
            `-- metadata/
                |-- run.json
                `-- reconciliation.json
```

`output/dataflow_products.sqlite` is the configured delivery database. `runs/<pipeline_id>/<run_id>/database/dataflow_products.sqlite` is the database snapshot stored with that immutable run. The `.dataflow/` directory contains internal manifest, lock, and schema-registry state. Staging directories are temporary working areas and are not part of the published run layout.

### v0.2.0 boundaries

The implemented database connector reads SQLite tables in read-only mode. The database publisher writes SQLite data products transactionally. PostgreSQL, SQL Server, SAP, Veeva, REST vendor APIs, FHIR, SFTP, CDC, and event-stream connectors are not represented as implemented integrations in this release. They require dedicated adapters, credentials, API/version support, and integration tests.

The multi-source runner is a local, bounded-volume implementation. It currently materializes source rows in memory. Do not use it as an unbounded production ingestion service or load real patient, clinical, safety, or confidential company data into the public example repository.
