.PHONY: install test test-unit test-integration lint typecheck format run docs example docker-up docker-down coverage

PYTHON ?= .venv/Scripts/python.exe

install:
	uv pip install -p .venv -e ".[dev,docs]"

format:
	$(PYTHON) -m black src tests examples
	$(PYTHON) -m ruff check src tests examples --fix

lint:
	$(PYTHON) -m ruff check src tests examples

typecheck:
	$(PYTHON) -m mypy

test:
	$(PYTHON) -m pytest tests

test-unit:
	$(PYTHON) -m pytest tests/unit tests/property

test-integration:
	$(PYTHON) -m pytest tests/integration

coverage:
	$(PYTHON) -m pytest tests --cov

run:
	$(PYTHON) -m uvicorn helix.api.main:app --reload --port 8000

docs:
	$(PYTHON) -m mkdocs serve

build-docs:
	$(PYTHON) -m mkdocs build

example:
	PYTHONPATH=examples/bank_account $(PYTHON) -m bank_account.runner

docker-up:
	docker-compose up --build -d

docker-down:
	docker-compose down
