# Product Roadmap

Roadmap items describe intended capabilities, not completed features.

## Phase 0 — Foundation (v0.1.x)

- [x] Python package and CLI
- [x] Local CSV, JSON, and JSONL ingestion
- [x] Optional XLSX and Parquet support
- [x] Mapping and row-level data contracts
- [x] Bronze snapshot, Silver output, Quarantine, manifest, checksum, and local lock
- [x] Synthetic pharmaceutical sales example
- [x] Duplicate-key detection across invalid and valid rows
- [x] Initial tests and architecture documentation

## Phase 1 — Multi-Source Foundation (v0.2.0)

- [x] Multi-source pipeline configuration and independent source contracts
- [x] CSV, XLSX, JSONL, and read-only SQLite source ingestion
- [x] Source-specific mappings and transformations
- [x] Product Master canonical ID and identifier crosswalk
- [x] Unambiguous product matching for sales and inventory
- [x] Per-source Bronze, Silver, Quarantine, and metadata outputs
- [x] Content-addressed schema snapshots
- [x] Workspace/market currency policy and product-specific unit conversion
- [x] Dependency-aware selective reprocessing
- [x] Source reconciliation and product-level data products
- [x] CSV/Parquet exports and SQLite database publishing

## Phase 2 — Core Reliability and Observability

- [ ] Schema compatibility policies (backward/forward/full)
- [ ] Structured logging and metrics
- [ ] Configurable retry policy and dead-letter handling
- [ ] Data profiling and quality scorecards
- [ ] Cross-field and dataset-level validation rules
- [ ] Large-file streaming and bounded-memory processing
- [ ] Recovery of interrupted multi-source runs

## Phase 3 — Connector Platform

- [ ] Formal connector capability and configuration models
- [ ] PostgreSQL and SQL Server connectors
- [ ] REST API connector with pagination, OAuth, rate limits, and checkpoints
- [ ] SFTP and object-storage connectors
- [ ] Connector contract test kit
- [ ] CDC adapter interface

## Phase 4 — Pharmaceutical Domain Pack

- [x] Initial Product Master model and identifier crosswalk
- [ ] Governed identifier review workflow and survivorship rules
- [x] Initial commercial sales contract
- [x] Initial inventory, lot, and expiry contract
- [ ] Broader pricing, supplier, and manufacturing contracts
- [ ] openFDA, DailyMed, RxNorm, and ClinicalTrials.gov adapters
- [ ] Versioned terminology and standard profiles
- [ ] Synthetic end-to-end pharmaceutical data products

## Phase 5 — Advanced Pharmaceutical Domains

- [ ] FHIR adapter and resource profiles
- [ ] CDISC SDTM and ADaM validation profiles
- [ ] ICH E2B(R3) interchange validation
- [ ] MedDRA and WHODrug licensed terminology adapters
- [ ] Manufacturing, LIMS, MES, quality, and regulatory models
- [ ] Patient/RWE privacy controls and governed cohort products

## Phase 6 — Platform Services

- [ ] PostgreSQL metadata service
- [ ] Worker service and distributed execution
- [ ] Scheduling and event-triggered execution
- [ ] Authentication, RBAC, tenant isolation, and secrets integration
- [ ] Audit, lineage explorer, monitoring, alerting, retention, backup, and recovery

## Phase 7 — DataFlow Studio

- [ ] Connection management UI
- [ ] Data catalog and schema explorer
- [ ] Mapping and contract editor
- [ ] Visual pipeline builder
- [ ] Quality and quarantine center
- [ ] Run history and lineage explorer
- [ ] Governance and administration screens

## Phase 8 — Production Hardening

- [ ] Performance and scale benchmarks
- [ ] Security threat model and penetration testing
- [ ] Disaster recovery testing
- [ ] Upgrade and migration strategy
- [ ] Operational runbooks and SLOs
- [ ] Formal validation evidence where required by intended use
