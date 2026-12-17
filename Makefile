.PHONY: install test lint run-local
install:
	pip install -e ".[dev]"
test:
	pytest
lint:
	ruff check .
run-local:
	python -m lake_etl.job --input data --output output
