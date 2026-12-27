# Multi-Source Pharmaceutical Integration

## Purpose

This guide describes the v0.2.0 local integration pipeline for Product Master, Sales Transactions, and Inventory Snapshot sources.

## Source responsibilities

| Source | Format in the example | Canonical role |
|---|---|---|
| Product Master | CSV | Canonical product catalog and identifier crosswalk |
| Sales Transactions | XLSX | Commercial transaction facts |
| Inventory Snapshot | JSONL | Warehouse and batch-level inventory facts |

Each source is independently configured in `examples/pharma_multi_source/pipeline.yml`. Source mappings convert vendor-specific headers to the pipeline's standardized field names. Contracts define required fields, types, uniqueness, and row-level constraints.

## Product identity resolution

The Product Master source defines the canonical `product_id`. Dependent sources define one or more `product_match_rules` that map a source identifier column to a Product Master identifier column. Identifiers are normalized according to the configured strategy (`trim_upper`, `trim_casefold`, or `exact`).

A source row is linked only when all successful match rules resolve to one canonical product. No match is quarantined as `PRODUCT_NOT_FOUND`; conflicting matches are quarantined as `AMBIGUOUS_PRODUCT_MATCH`.

## Currency and unit policies

The workspace-level `currency_policy.allowed_codes` value controls accepted currencies. No currency code is embedded in the processing engine. Currency amounts remain separated by currency in `product_sales_summary`; the pipeline never adds unlike currencies.

The `quantity_policy.conversions` dictionary defines how source units convert into one base unit. For example, the example maps `BOX` to 30 `EA`, and `PACK` to 10 `EA`. These factors are demo assumptions and must be replaced with approved product/market packaging rules for a real company.

## Incremental behavior

Each source receives a SHA-256 source hash and a configuration fingerprint. Its fingerprint also includes configured dependency fingerprints. A source is reused only when its source content, source configuration, pipeline version, and dependencies are unchanged.

- Sales file changed: sales is reprocessed; Product Master and Inventory can be reused.
- Inventory file changed: inventory is reprocessed; Product Master and Sales can be reused.
- Product Master changed: Product Master and all dependent sources are reprocessed so product identity resolution is refreshed.
- Workspace export settings changed: source datasets can be reused while data products are republished.

## Outputs

Every source receives separate Bronze, Silver, Quarantine, and metadata folders. Schema snapshots are also stored in `.dataflow/schema_registry/<source_id>/<fingerprint>.json`.

The pipeline publishes:

- `product_catalog`: accepted canonical Product Master rows.
- `product_sales_summary`: totals by product, currency, and base unit.
- `product_inventory_summary`: totals by product and base unit, including lot and expiry indicators.
- `product_integrated`: one row per canonical product with JSON-encoded currency and unit breakdowns.

A SQLite database mirrors these data products in `df_`-prefixed tables. CSV and Parquet files are written according to `exports.formats`.

## Reconciliation

For every source, the runner enforces:

`input_rows = accepted_rows + rejected_rows`

The runner also verifies that every product reference in sales and inventory data products resolves to an accepted Product Master identifier.

## Operational limitations

The local implementation reads source files and SQLite tables into memory. SQLite extraction is read-only. SQLite publishing is transactional. Parquet output requires `pyarrow` installed via the `parquet` extra. No production SAP, Veeva, PostgreSQL, SQL Server, REST vendor, FHIR, SFTP, or CDC connector is claimed by this release.

Currency acceptance can be configured globally and, where a market field is available, at market level through `allowed_codes_by_market`. Quantity conversion supports global factors and product-specific overrides. Packaging conversion factors in the example are synthetic assumptions; production factors must come from approved product/market master data and packaging definitions.
