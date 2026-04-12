.PHONY: test up seed smoke

test:
	python -m pytest -q

up:
	docker compose up -d postgres airflow-init airflow-scheduler airflow-webserver

seed:
	POSTGRES_PASSWORD=platform POSTGRES_HOST=localhost python scripts/load_oltp_from_csv.py

smoke:
	POSTGRES_PASSWORD=platform POSTGRES_HOST=localhost python scripts/run_pipeline_once.py
