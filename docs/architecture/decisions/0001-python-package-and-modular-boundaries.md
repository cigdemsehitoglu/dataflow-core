# ADR 0001: Python Package and Modular Boundaries

- Status: Accepted
- Date: 2026-12-26

## Context

The platform must be easy to develop locally while remaining reusable by independent applications such as PharmaPulse.

## Decision

Use Python as the primary implementation language. Keep the initial importable core in `src/dataflow_core/` and preserve clear boundaries for future core, connector, and domain-pack distributions.

## Consequences

- A single editable install is simple for initial development.
- Public interfaces can stabilize before packages are split.
- Domain code must not become a dependency of the universal core.
