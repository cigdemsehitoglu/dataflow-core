# ADR 0003: Local-File MVP and Columnar Storage Direction

- Status: Accepted
- Date: 2026-12-26

## Context

The first release must be testable on a developer workstation without requiring cloud accounts or enterprise source credentials.

## Decision

Start with local CSV, JSON, and JSONL connectors. Add optional XLSX and Parquet support. Use Parquet as a preferred analytical storage format when the optional Arrow dependency is installed.

## Consequences

- The first workflow is reproducible and inexpensive to run.
- Database, API, FHIR, SFTP, and vendor connectors remain explicit future work.
- The initial row-oriented execution is not a distributed large-data engine.
