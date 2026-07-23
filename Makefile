.PHONY: install test coverage lint benchmark run-api clean

install:
	python -m pip install -e ".[dev,api]"

test:
	pytest

coverage:
	pytest --cov=chronosflow --cov-report=term-missing

lint:
	ruff check .

benchmark:
	PYTHONPATH=src python benchmarks/priority_queue.py --operations 50000
	PYTHONPATH=src python benchmarks/throughput.py --jobs 1000 --workers 8

run-api:
	chronosflow --database chronosflow.db serve --workers 4

clean:
	rm -rf .pytest_cache .coverage htmlcov .mypy_cache .ruff_cache build dist *.egg-info
	find . -type d -name __pycache__ -prune -exec rm -rf {} +
