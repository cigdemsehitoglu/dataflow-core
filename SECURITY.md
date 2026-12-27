# Security Policy

## Scope

This repository is an early-stage software foundation. It is not yet a hardened multi-tenant service and must not be used to process production patient, clinical-trial, pharmacovigilance, or confidential enterprise data without a separate security and validation assessment.

## Reporting a vulnerability

Do not disclose credentials, patient data, or exploit details in a public issue. Use the repository owner's private security reporting channel when one is configured. Until then, do not submit sensitive evidence publicly.

## Current security expectations

- Keep secrets outside source control.
- Use least-privilege credentials for source systems.
- Restrict input and output directories to approved locations.
- Treat source files and external API payloads as untrusted input.
- Avoid logging row-level sensitive data.
- Review licensing, data rights, privacy, and retention before ingestion.

## Planned controls

Authentication, authorization, tenant isolation, secret rotation, encryption, immutable audit events, retention enforcement, backup and recovery, dependency scanning, and security testing are planned platform capabilities. Their presence in the roadmap is not a certification or compliance claim.
