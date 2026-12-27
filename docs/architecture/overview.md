# Architecture Overview

## 1. Architectural goals

DataFlow Core is designed around five boundaries:

- **Sources:** operational systems, vendor platforms, files, databases, APIs, and event streams.
- **Connectors:** source-specific communication and extraction mechanics.
- **Universal Core:** reusable ingestion, schema, mapping, validation, transformation, execution, storage, and metadata capabilities.
- **Domain extensions:** industry models, terminology, identifiers, and business rules.
- **Consumers:** warehouses, APIs, analytical applications, and forecasting platforms.

## 2. Control plane and data plane

The long-term platform separates the control plane from the data plane.

### Control plane

Owns tenants, workspaces, connector configurations, credentials references, pipeline definitions, schema versions, run state, schedules, policies, and audit events.

### Data plane

Executes extraction, validation, transformation, storage, reconciliation, and publication. Workers should be stateless where practical and use durable checkpoints and metadata.

The local MVP combines these concerns in one process. The boundary is documented now so service deployment can be introduced without changing domain contracts.

## 3. Connector and domain separation

A connector exposes resources and extracts source-native records. It must not decide whether a field is a net sale, adverse reaction, batch, or patient event.

A domain pack defines canonical meaning and constraints. It must not implement low-level vendor authentication or pagination.

A pipeline composes a connector, source resource, domain contract, transformation steps, and destination policy.

## 4. Data lifecycle

1. **Landing:** incoming delivery, not modified by the processing engine.
2. **Bronze:** immutable source snapshot with source identifier, extraction time, checksum, and schema evidence.
3. **Silver:** validated and standardized records with source-level semantics preserved.
4. **Gold:** application-ready and business-oriented data products.
5. **Quarantine:** invalid, ambiguous, or policy-blocked records with structured reason codes.
6. **Metadata:** manifests, run records, contracts, schema versions, quality results, and lineage references.

Gold is a consumer-facing modeling layer. The generic engine should not invent business aggregates without an explicit domain transformation.

## 5. Reliability model

The target reliability pattern is at-least-once extraction plus idempotent processing and controlled publication. Exactly-once behavior cannot be assumed across arbitrary third-party systems. Connectors provide checkpoints where supported; the engine uses source identity, content hashes, run identifiers, and idempotency keys to prevent duplicate published results.

A run writes to a staging location first. Outputs are published only after processing and reconciliation succeed. Manifests are updated atomically. Recovery logic must detect orphaned staging directories and published runs without manifest entries.

## 6. Schema and contract lifecycle

Schemas are versioned and immutable once used by a published run. Compatible additions can be accepted under policy; breaking changes require explicit approval or a new contract version. Mapping decisions, type conversions, defaults, and business rules are visible and testable.

## 7. Pharmaceutical extension boundaries

The pharmaceutical extension owns:

- Commercial, supply chain, manufacturing, clinical, safety, patient RWE, quality/regulatory, and finance models.
- Product, substance, package, manufacturer, market, batch, and facility reference models.
- Identifier crosswalks and terminology adapters.
- Versioned FHIR, CDISC, ICH E2B, MedDRA, WHODrug, RxNorm, ATC, and GS1/EPCIS profiles as applicable.
- Pharma-specific business and quality rules.

Licensed terminology payloads and confidential vendor datasets must be obtained and stored under their applicable licenses. They must not be committed to the public repository by default.

## 8. Security and governance

Security is cross-cutting. The target architecture includes tenant isolation, role and attribute-based access, secrets management, encryption, audit, privacy classification, masking, retention, backup, and incident monitoring. A control is not considered implemented merely because it appears in a diagram or roadmap.

Regulatory suitability depends on intended use, validation evidence, deployment, procedures, and organizational controls. The project makes no certification or compliance claim.
