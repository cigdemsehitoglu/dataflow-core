"""Command-line interface for DataFlow Core."""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence
from pathlib import Path

from pydantic import ValidationError

from dataflow_core import __version__
from dataflow_core.config import load_pipeline_config
from dataflow_core.engine.runner import run_pipeline
from dataflow_core.exceptions import DataFlowError
from dataflow_core.multisource.config import load_multi_source_config
from dataflow_core.multisource.runner import run_multi_source_pipeline


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="dataflow", description="DataFlow Core command-line interface")
    parser.add_argument("--version", action="version", version=f"DataFlow Core {__version__}")
    subparsers = parser.add_subparsers(dest="command", required=True)

    run_parser = subparsers.add_parser("run", help="Run a pipeline from a YAML configuration")
    run_parser.add_argument("config", type=Path)
    run_parser.add_argument("--force", action="store_true", help="Run even when the source is unchanged")

    validate_parser = subparsers.add_parser("validate-config", help="Validate a single-source pipeline YAML file")
    validate_parser.add_argument("config", type=Path)

    validate_multi_parser = subparsers.add_parser(
        "validate-multi-config", help="Validate a multi-source integration pipeline YAML file"
    )
    validate_multi_parser.add_argument("config", type=Path)

    run_multi_parser = subparsers.add_parser(
        "run-multi", help="Run a multi-source integration pipeline"
    )
    run_multi_parser.add_argument("config", type=Path)
    run_multi_parser.add_argument("--force", action="store_true", help="Reprocess all configured sources")

    return parser


def main(argv: Sequence[str] | None = None) -> None:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        if args.command == "validate-config":
            single_config = load_pipeline_config(args.config)
            print(f"Configuration is valid: {args.config}")
            print(f"Pipeline: {single_config.pipeline_id} | Dataset: {single_config.dataset_id}")
            return
        if args.command == "run":
            single_config = load_pipeline_config(args.config)
            result = run_pipeline(single_config, force=args.force)
            print(json.dumps(result.__dict__ if hasattr(result, "__dict__") else {
                field: getattr(result, field) for field in result.__dataclass_fields__
            }, indent=2, default=str))
            if result.status not in {"SUCCEEDED", "SKIPPED"}:
                raise SystemExit(1)
            return
        if args.command == "validate-multi-config":
            multi_config = load_multi_source_config(args.config)
            print(f"Configuration is valid: {args.config}")
            print(f"Pipeline: {multi_config.pipeline_id} | Sources: {len(multi_config.sources)}")
            for source in multi_config.sources:
                print(f"- {source.source_id}: {source.domain} ({source.format})")
            return
        if args.command == "run-multi":
            multi_config = load_multi_source_config(args.config)
            multi_result = run_multi_source_pipeline(multi_config, force=args.force)
            print(json.dumps({
                field: getattr(multi_result, field) for field in multi_result.__dataclass_fields__
            }, indent=2, default=str))
            if multi_result.status not in {"SUCCEEDED", "SKIPPED"}:
                raise SystemExit(1)
            return
        parser.error("Unknown command")
    except (DataFlowError, ValidationError, ValueError, OSError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        raise SystemExit(2) from exc


if __name__ == "__main__":
    main()
