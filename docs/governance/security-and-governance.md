# Security and Governance

## Design objectives

- Isolate organizations, workspaces, and datasets.
- Apply least privilege to users, services, and connectors.
- Keep credentials in a secrets manager, never in pipeline YAML or Git.
- Encrypt network traffic and stored sensitive data.
- Classify data before it is published to broader consumers.
- Minimize personal and health information.
- Record administrative and data-processing actions in an auditable history.
- Apply retention, deletion, backup, and recovery policies.
- Monitor data access and pipeline execution without logging sensitive payloads.

## Target architecture

The platform is expected to implement identity and access management, RBAC and selected ABAC policies, secret references, tenant isolation, encryption, audit events, privacy classification, masking, retention enforcement, backup, and recovery.

## Current state

The initial local MVP has no authentication, authorization, tenant isolation, secrets manager, encryption-at-rest implementation, immutable audit service, or production monitoring. It must not be treated as a secure production service.

## Regulatory context

HIPAA, GDPR, KVKK, GxP, 21 CFR Part 11, and other requirements depend on the data, intended use, jurisdiction, system role, validation evidence, organizational procedures, and deployment controls. This project does not claim compliance or certification. A qualified assessment is required before regulated use.
