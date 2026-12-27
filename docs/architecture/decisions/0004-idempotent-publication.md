# ADR 0004: Idempotent Processing and Staged Publication

- Status: Accepted
- Date: 2026-12-26

## Context

Inputs may be delivered more than once, and failed processing must not expose partially written outputs.

## Decision

Calculate streaming SHA-256 checksums, record pipeline versions in a manifest, skip unchanged successful inputs, write run outputs to a staging directory, and atomically move the completed run directory into the published runs area.

## Consequences

- Repeated inputs do not create new output runs unless forced or the pipeline version changes.
- The initial manifest is local JSON metadata and is not a distributed transactional catalog.
- Production deployments will require stronger concurrency control and recovery reconciliation.
