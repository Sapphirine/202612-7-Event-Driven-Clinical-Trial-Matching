# Common tasks. Works with GNU make on Linux/macOS and from Git Bash on Windows.
# Python: the project venv (.venv/Scripts on Windows, .venv/bin elsewhere), else python3; override with PY=...
PY ?= $(firstword $(wildcard .venv/Scripts/python.exe .venv/bin/python) python3)
RUFF ?= $(PY) -m ruff

.PHONY: setup test lint up demo demo-stop quickstart

setup:  ## create or reuse .venv, install the pinned packages and ctm, run the tests and the quickstart
	$(PY) scripts/bootstrap.py

test:  ## run the test suite (tests needing Kafka/PostgreSQL skip when those are not running)
	$(PY) -m pytest -q

lint:  ## ruff with the rules in pyproject.toml (needs the dev extra, which make setup installs)
	$(RUFF) check .

up:  ## start Kafka and PostgreSQL in Docker
	docker compose up -d kafka postgres

demo:  ## start the live demo (see scripts/demo_live.py)
	$(PY) scripts/demo_live.py start

demo-stop:  ## stop the live demo
	$(PY) scripts/demo_live.py stop

quickstart:  ## five-minute tour on synthetic patients; no Docker, data or API key
	$(PY) scripts/quickstart.py
