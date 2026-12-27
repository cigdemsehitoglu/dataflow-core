# Data Handling Rules

## Repository rules

- Commit synthetic fixtures only.
- Do not commit real patient or subject-level data.
- Do not commit company-confidential exports, credentials, API tokens, private keys, or connection strings.
- Do not commit licensed terminology datasets or proprietary vendor data.
- Review all sample files before public release.

## Processing rules

- Treat all source files and API responses as untrusted input.
- Preserve raw source evidence separately from transformed outputs.
- Record source, ingestion timestamp, checksum, schema version, and pipeline version.
- Apply data minimization before creating analytical data products.
- Keep direct identifiers out of forecasting datasets unless a documented, lawful, and approved use case requires them.
- Apply domain-specific access, retention, masking, and audit requirements before production use.

## Public demo policy

Examples in this repository use synthetic data. Any external public data adapter must document the source, update frequency, license, limitations, and permitted uses.
