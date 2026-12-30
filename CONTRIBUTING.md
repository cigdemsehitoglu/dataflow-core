# Contributing

## Development environment

- Python 3.11 or later.
- Create and activate a virtual environment.
- Install with `python -m pip install -e ".[dev,excel,parquet]"`.

## Quality checks

Run the following before submitting changes:

```bash
ruff check .
mypy src/dataflow_core
pytest --cov=dataflow_core --cov-report=term-missing
```

Format every Python file you add or modify, then verify it with Ruff:

```bash
ruff format path/to/changed_file.py
ruff format --check path/to/changed_file.py
```

The CI workflow checks formatting for Python files changed in the pull request. It does not reformat unrelated files or make the existing repository-wide formatting backlog a blocker for focused contributions.

## Engineering rules

1. Keep connector mechanics separate from domain rules.
2. Keep public interfaces typed and documented.
3. Add unit tests for each new behavior and failure mode.
4. Add integration or contract tests when changing connector interfaces.
5. Never commit credentials, private datasets, patient information, licensed terminology files, or company-confidential records.
6. Preserve source data and make transformations explicit and versioned.
7. Do not silently coerce ambiguous values or silently discard invalid records.
8. Document compatibility and migration implications for schema changes.

## Pull request expectations

A pull request should include a clear problem statement, design notes, tests, operational considerations, and documentation updates. Breaking changes must be called out explicitly.
