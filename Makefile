install:
	python -m pip install -e ".[dev,excel,parquet]"

test:
	pytest

lint:
	ruff check .
	ruff format --check .

format:
	ruff format .

check: lint test
