# Connector SDK

## Responsibilities

A connector is an adapter between DataFlow and one source technology or vendor system. It should expose capabilities and provide predictable extraction behavior.

The target connector lifecycle includes:

1. Validate configuration and required credentials.
2. Test connectivity and report a safe health status.
3. Discover available resources.
4. Discover source schema and source metadata.
5. Extract records or files using pagination or incremental checkpoints when supported.
6. Return source-native values with extraction metadata.
7. Translate source-specific errors into typed DataFlow errors.
8. Close sessions and release resources.

## Initial interface

The initial `BaseConnector` protocol is intentionally small. It will evolve to explicit configuration, capability, resource, batch, and checkpoint models before production connector development.

## Connector quality requirements

- Never log secrets or full sensitive records.
- Use bounded retries for transient failures and do not retry permanent authorization or validation failures.
- Respect vendor rate limits and API terms.
- Make pagination and checkpoint behavior deterministic.
- Surface schema drift rather than silently dropping columns.
- Include unit tests and connector contract tests.

## Planned connector groups

- File: CSV, JSON, JSONL, XLSX, Parquet.
- Database: PostgreSQL, SQL Server, MySQL, Oracle where authorized.
- API: REST, OData, OAuth-based vendor APIs.
- Healthcare: FHIR resources and approved healthcare data interfaces.
- Enterprise transfer: SFTP and managed object storage.
- Vendor: SAP, Veeva, EDC, CTMS, LIMS, MES, WMS, and other licensed systems.
- Streaming: Kafka and cloud event platforms when required.


## Implemented v0.2.0 connectors

- `file.local`: CSV, JSON, JSONL, XLSX (optional `excel` extra), and Parquet (optional `parquet` extra).
- `database.sqlite`: read-only extraction from a configured SQLite table. The connector requires an explicit `table_name` and never modifies the source database.

The v0.2.0 multi-source runner selects the connector from the source `format`. PostgreSQL, SQL Server, REST, FHIR, SFTP, and vendor-specific integrations remain planned adapters.
