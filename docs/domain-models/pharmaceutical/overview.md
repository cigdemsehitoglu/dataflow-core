# Pharmaceutical Domain Model

The Pharmaceutical Data Pack is the first planned industry extension. It is separate from the universal processing engine.

## Domain areas

| Domain | Example source systems | Example data products |
|---|---|---|
| Commercial | ERP, CRM, distributors, market data | Sell-in, sell-out, HCP engagement, market share |
| Supply chain | ERP, WMS, TMS, procurement | Inventory, purchase orders, supplier performance, expiry risk |
| Manufacturing | MES, LIMS, sensors, serialization | Production orders, batch records, process events |
| Clinical | EDC, CTMS, eTMF, registries | Study metadata, site milestones, SDTM and ADaM datasets |
| Pharmacovigilance | Safety systems, ICSR, E2B | Cases, suspect drugs, coded reactions, signal inputs |
| Patient and RWE | EHR, claims, registries, FHIR | Cohorts, treatment patterns, dispensing events |
| Quality and regulatory | QMS, CAPA, RIM, recall systems | Deviations, CAPA, submissions, authorizations |
| Finance and pricing | ERP Finance, FP&A, pricing | Net revenue, rebates, cost, margin, price history |
| External intelligence | FDA, EMA, WHO, NLM, CMS | Product reference, labels, trials, safety and market context |

## Product identity hierarchy

Product identity must not be reduced to one interchangeable identifier. The model distinguishes substance, medicinal product, strength, dose form, package, market authorization, manufacturer, and source-specific identifiers.

Identifier crosswalks should record the issuing authority, identifier type, value, validity dates, source, and match confidence. Conflicting matches require review.

## Commercial event distinctions

Sell-in, sell-out, prescriptions, dispensing, and patient administration are distinct events with different grain, source, timing, and interpretation. They must not be merged into a single sales fact table.

## Patient and clinical privacy

The default design avoids moving direct identifiers into analytical products. Data minimization, permitted purpose, consent/legal basis where applicable, de-identification, access restrictions, retention, and re-identification risk must be assessed before real data is processed.

## Terminology and standards

Standard adapters may support FHIR, CDISC SDTM/ADaM, ICH E2B(R3), MedDRA, WHODrug, RxNorm, WHO ATC/DDD, and GS1/EPCIS. Each adapter must pin versions and validate licensing, publication status, implementation guides, and local regulatory requirements. Licensed terminology content must not be committed to this repository.
