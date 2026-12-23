.PHONY: install test test-unit test-integration test-e2e lint format typecheck check fmt plan package clean precommit review record-yaml

# Glue 5.0 runs Python 3.11; every target uses the tools in .venv, built from it.
PYTHON := python3.11
BIN := .venv/bin

install:
	$(PYTHON) -m venv .venv
	$(BIN)/pip install -e ".[dev]"
	@if git rev-parse --git-dir >/dev/null 2>&1; then $(BIN)/pre-commit install; \
	else echo "Not a git repository yet: run 'git init', then '$(BIN)/pre-commit install'."; fi

test:
	$(BIN)/pytest

test-unit:
	$(BIN)/pytest tests/unit

test-integration:
	$(BIN)/pytest tests/integration

test-e2e:
	$(BIN)/pytest tests/end_to_end

lint:
	$(BIN)/ruff check src/ tests/

format:
	$(BIN)/ruff format src/ tests/

typecheck:
	$(BIN)/mypy src/

precommit:
	PATH="$(CURDIR)/$(BIN):$$PATH" $(BIN)/pre-commit run --all-files

check: precommit test

# The review state of a job's test data, and the review: line to set: make review JOB=<job>
review:
	$(BIN)/python -m tests.review $(JOB)

# Records that the YAML, the functions, the test data and Terraform are in line with each
# other, for the YAML check of every commit. Run it once they are, before git add.
record-yaml:
	$(BIN)/python -m scripts.yaml_check --record

fmt:
	terraform fmt -recursive infra/terraform/

# Plans the main stack against one environment's state and variables: make plan ENV=prod (or dev).
plan:
	@test -n "$(ENV)" || { echo "Usage: make plan ENV=prod or make plan ENV=dev"; exit 1; }
	terraform -chdir=infra/terraform init -reconfigure -backend-config="key=kpi_lakehouse/$(ENV)/terraform.tfstate"
	terraform -chdir=infra/terraform plan -var-file=$(ENV).tfvars

package:
	mkdir -p lib
	rm -f lib/kpi_lakehouse.zip
	cd src && find kpi_lakehouse -type f \
	  -not -path '*/__pycache__/*' \
	  -not -path 'kpi_lakehouse/contracts/*' \
	  -not -path 'kpi_lakehouse/source_servers.yaml' \
	  -not -path 'kpi_lakehouse/destination_servers.yaml' \
	  -not \( -path '*/jobs/*' -name '*.yaml' \) \
	  | zip -q -X "$(CURDIR)/lib/kpi_lakehouse.zip" -@

clean:
	rm -rf __pycache__ .pytest_cache .mypy_cache .ruff_cache dist *.egg-info
	find . -type d -name __pycache__ -exec rm -rf {} +
