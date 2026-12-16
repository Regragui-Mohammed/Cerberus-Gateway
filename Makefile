PYTHON ?= $(shell if [ -f venv/bin/python ]; then echo venv/bin/python; else echo python3; fi)
PYTEST ?= $(shell if [ -f venv/bin/pytest ]; then echo venv/bin/pytest; else echo pytest; fi)
MYPY ?= $(shell if [ -f venv/bin/mypy ]; then echo venv/bin/mypy; else echo mypy; fi)
DBT ?= $(shell if [ -f $(CURDIR)/venv/bin/dbt ]; then echo $(CURDIR)/venv/bin/dbt; else echo dbt; fi)

.PHONY: install test typecheck check firewall certs up down run worker dashboard demo attack dbt-run dbt-test snapshot gdpr-purge clean

install:
	pip install -r requirements.txt

test:
	$(PYTEST) -v

typecheck:
	$(MYPY) --strict src/ tests/ scripts/

check: typecheck test

firewall:
	chmod +x config/setup_firewall.sh && ./config/setup_firewall.sh

certs:
	chmod +x config/generate_certs.sh && ./config/generate_certs.sh

up:
	docker compose up -d

down:
	docker compose down

run:
	$(PYTHON) -m src.main

worker:
	$(PYTHON) -m src.worker

dashboard:
	$(PYTHON) -m uvicorn src.dashboard_api:app --host 127.0.0.1 --port 8080

demo:
	$(PYTHON) scripts/simulate_demo.py

attack:
	$(PYTHON) scripts/simulate_demo.py --attack

dbt-run:
	cd dbt_cerberus && $(DBT) run --profiles-dir .

dbt-test:
	cd dbt_cerberus && $(DBT) test --profiles-dir .

snapshot:
	$(PYTHON) scripts/export_dvc_snapshot.py

gdpr-purge:
	./scripts/gdpr_purge_tenant.sh $(TENANT)

clean:
	rm -rf .pytest_cache .mypy_cache __pycache__ src/__pycache__ tests/__pycache__ scripts/__pycache__
