# Pipeline Configuration

Pipelines are described in YAML and validated into typed configuration models.

## Required fields

- `pipeline_id`: stable pipeline identifier.
- `source_id`: stable source-system identifier.
- `dataset_id`: stable target dataset identifier.
- `input_path`: local input file path. Relative paths are resolved from the YAML file directory.
- `output_dir`: output root. Relative paths are resolved from the YAML file directory.

## Source options

`input_format` supports `auto`, `csv`, `json`, `jsonl`, `xlsx`, and `parquet`. XLSX requires the `excel` extra; Parquet requires the `parquet` extra. CSV delimiter, worksheet name, and JSON records key can be configured.

## Mapping

`column_mapping` maps source column names to target names. By default, unmapped columns are preserved. Set `keep_unmapped_columns: false` to retain only explicitly mapped source columns.

## Transformations

The initial built-in transformations are `trim`, `lowercase`, `uppercase`, and `null_if_empty`. Transformations are explicit and applied to target columns after mapping and before contract validation.

## Data contract

- `required_columns`: columns that must be present in the mapped schema.
- `allowed_columns`: the complete approved schema when `allow_unknown_columns` is false. If omitted, declared contract columns form the approved schema.
- `non_nullable_columns`: columns that must have a non-empty value for every accepted row.
- `field_types`: supported types are `string`, `integer`, `float`, `boolean`, `date`, and `datetime`.
- `column_rules`: supports `min_value`, `max_value`, `allowed_values`, and `regex`.
- `unique_by`: columns used to detect duplicate business keys. The first valid record is accepted; subsequent duplicates are quarantined.

## Output

`output_format` supports `csv`, `jsonl`, and `parquet`. Quarantine is written as JSONL to preserve structured error details. Each run directory includes a Bronze source snapshot, Silver accepted output, Quarantine output, and metadata.

## Idempotency

The manifest compares the source SHA-256 checksum and pipeline version. An unchanged source and pipeline version reuses the previous successful run. Use `--force` for an intentional reprocessing run. Change the pipeline version when transformation or contract semantics change.

## Example

See `examples/pharma_sales/pipeline.yml`.


## Multi-source pipelines

Use `dataflow validate-multi-config <file>` to validate a multi-source configuration and `dataflow run-multi <file>` to execute it. The v0.2.0 example is `examples/pharma_multi_source/pipeline.yml`. Each source has an independent connector format, mapping, transformation set, data contract, domain, dependency list, and product identifier match rules. The Product Master source must be configured as the canonical product identity source.
