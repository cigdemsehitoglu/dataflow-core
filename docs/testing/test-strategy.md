# Test Strategy

## Test layers

1. Unit tests: deterministic functions, type conversion, mapping, validation, checksum behavior, and manifest lookup.
2. Connector contract tests: every connector must meet the same lifecycle and error-handling expectations.
3. Integration tests: extraction through publication, including locks, manifests, quarantine, and failure recovery.
4. End-to-end tests: complete synthetic business scenarios using versioned contracts.
5. Security tests: tenant isolation, secret handling, access policy, and sensitive-data logging.
6. Performance tests: bounded memory, throughput, concurrency, and recovery under load.

## Required invariants

- Input rows equal accepted rows plus quarantined rows for row-level validation outcomes.
- A successful run publishes all expected outputs and metadata.
- A failed run must not publish partial accepted data.
- Reprocessing an unchanged input under the same pipeline version is idempotent.
- A pipeline or dataset must not reuse another pipeline's manifest entry.
- Schema changes are visible and governed by compatibility policy.
- Sensitive values and credentials must not appear in logs or error messages.

## Current coverage

The initial suite tests configuration loading, checksums, mapping, strict schema behavior, type and value validation, quarantine, idempotency, and forced reprocessing. It does not yet provide security, concurrency, or large-scale performance certification.
