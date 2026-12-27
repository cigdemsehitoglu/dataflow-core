# Local Operations Guide

## Run outputs

Each successful pipeline creates a run directory under the configured output directory:

```text
output/
├── .dataflow/
│   ├── locks/
│   ├── manifests/
│   └── staging/
└── runs/
    └── <dataset_id>/
        └── <run_id>/
            ├── bronze/<original_source_file>
            ├── silver/accepted.<format>
            ├── quarantine/rejected.jsonl
            └── metadata/run.json
```

## Reprocessing

The same source checksum and pipeline version are skipped after a successful run. Use `dataflow run <config> --force` to create a new run intentionally. Increment the pipeline version when contract or transformation semantics change.

## Lock handling

A dataset-level lock prevents concurrent runs in the local MVP. If the process is forcibly terminated, a stale lock may remain. Confirm that no process is active before removing a stale lock file. A distributed lock service is required for multi-worker deployments.

## Recovery

The initial runner publishes a complete run directory before updating the manifest. A process interruption between those actions may leave an orphaned published run. The manifest recovery/reconciliation service is a planned reliability feature. Inspect run metadata before manually cleaning generated output.
