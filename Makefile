.PHONY: test up seed smoke

test:
	python -m pytest -q

up:
	docker compose up -d postgres airflow-init airflow-scheduler airflow-dag-processor airflow-apiserver

seed:
	python scripts/load_oltp_from_csv.py

smoke:
	python scripts/run_pipeline_once.py
