# ADR 0002: Connector and Domain Separation

- Status: Accepted
- Date: 2026-12-26

## Context

Different business domains use different semantics, while many technical source access patterns are shared.

## Decision

Connectors own transport, authentication, extraction, pagination, rate limiting, source discovery, and checkpoints. Domain packs own canonical models, terminology, identifier mapping, and business rules.

## Consequences

- A SQL connector can serve multiple domains.
- A domain pack can work with multiple connector types.
- Vendor-specific business assumptions must not leak into the universal core.
