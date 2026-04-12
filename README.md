# Commerce Product Data Platform

Batch data platform: **incremental ingestion**, **curated staging**, **hard data-quality gates**, and **SCD Type 2** into `dwh.dim_product`. **Airflow 2.8**, **PostgreSQL**, optional **S3/MinIO**, **Docker Compose**, **structured logging**, **no secrets in source**.

---

## 1. Problem

Product attributes in retail feeds (**accessories, jewelry, shoes**) **change over time**. Downstream analytics needs:

- **History** when prices or merchandising fields change—not silent overwrites.
- **One current row per product per feed**, because numeric IDs are **not globally unique** across unrelated OLTP tables.
- **Operational trust**: incremental loads, **idempotent** retries, **fail-fast** validation, and clear **observability**—not “best effort” scripts.

---

## 2. Solution

| Layer | What it does |
|--------|----------------|
| **Airflow** | DAG `product_dim_scd2_etl`: linear graph, retries + exponential backoff, `max_active_runs=1`. |
| **Incremental OLTP** | High-water mark on `id` per source (`meta.source_watermark`). |
| **File feed** | SHA-256 gate on `data/shoes.csv`; truncate/reload `oltp.shoes` when content changes. |
| **Staging** | Raw landing per `run_id`; curated **full snapshot** for the batch with windowed `category_avg_price`. |
| **Warehouse** | SCD2 in **parameterized SQL**: surrogate `product_sk`, natural key **`(product_nk, source_system)`**, partial **unique index** on current rows. |
| **DQ** | Baseline counts, nulls, duplicates, **allowed `source_system` values**, OLTP↔curated **row parity**, temporal SCD invariants. |
| **Config** | Pydantic `Settings` + **Airflow Connections** (`AIRFLOW_CONN_PLATFORM_POSTGRES`). |

---

## 3. Architecture

### Canonical flow (diagram)

```
OLTP Sources → Incremental Extraction → Staging
        → Curated Snapshot → SCD Type 2 Merge → Data Warehouse
                              ↓
                    Data Quality Layer
                              ↓
                    Airflow Orchestration
                              ↓
                    Monitoring & Logging
```

### Platform map

```
┌─────────────────────────────────────────────────────────────┐
│              AIRFLOW ORCHESTRATION (TaskFlow DAG)              │
└──────────────────────────────┬────────────────────────────────┘
                               │
     ┌─────────────────────────┼─────────────────────────┐
     ▼                         ▼                         ▼
┌─────────────┐      ┌─────────────────┐       ┌─────────────────┐
│ OLTP        │      │ Incremental      │       │ Optional S3     │
│ accessories │─────►│ extraction       │──────►│ Parquet archive │
│ jewelry     │      │ (watermarks)     │       └─────────────────┘
│ shoes+CSV   │      └────────┬─────────┘
└─────────────┘               ▼
                    ┌─────────────────┐
                    │ Staging RAW      │
                    └────────┬─────────┘
                             ▼
                    ┌─────────────────┐     ┌──────────────────┐
                    │ Curated snapshot │◄────│ DATA QUALITY     │
                    └────────┬─────────┘     └──────────────────┘
                             ▼
                    ┌─────────────────┐     ┌──────────────────┐
                    │ SCD Type 2 merge │◄────│ Post-merge DQ    │
                    └────────┬─────────┘     └──────────────────┘
                             ▼
                    ┌─────────────────┐
                    │ dwh.dim_product  │
                    └─────────────────┘
```

**Optional visuals:** add `Dataflow_Architecture.png` / `DAG.png` at repo root and they will render in Git hosting alongside this README.

---

## 4. Data flow (step-by-step)

1. **Baseline DQ** — Minimum rows on `oltp.accessories`, `oltp.jewelry`, `oltp.shoes` (configurable thresholds).
2. **Parallel extract (accessories, jewelry)** — `WHERE id > watermark` → `staging.stg_products_raw`; **`ON CONFLICT DO NOTHING`** on `(batch_id, source_system, product_nk)`; watermark updated in the **same transaction**. **`source_system` must equal `oltp_table`** (enforced in code).
3. **Shoes file gate** — If CSV hash unchanged, skip reload (log includes `batch_id`); else truncate + load `oltp.shoes`, update ledger and shoes watermark.
4. **Optional S3 export** — If `S3_ENDPOINT_URL` + `AWS_ACCESS_KEY_ID` set, write this batch’s raw incremental rows to Parquet; otherwise skip with structured reason + `batch_id`.
5. **Curated snapshot** — Transactional delete+insert for `run_id`: full OLTP union + `AVG(raw_price) OVER (PARTITION BY category)`.
6. **Staging DQ** — Non-empty; no nulls on required fields; no duplicate `(product_nk, source_system)`; `source_system` ∈ allowed set (from `data_quality/constants.py`); **exact row-count parity** with OLTP.
7. **SCD2 merge** — Single transaction: expire changed current rows; insert new currents where missing.
8. **Warehouse DQ** — One current per `(product_nk, source_system)`; current rows use `effective_end_date = 9999-12-31`; **non-current rows must not** use open horizon; **start ≤ end** for all versions.

---

## 5. SCD Type 2 explanation

| Element | Role |
|---------|------|
| `product_sk` | Surrogate key (`BIGSERIAL`). |
| `(product_nk, source_system)` | **Composite natural key**—avoids cross-feed ID collisions. |
| `effective_start_date` / `effective_end_date` | Version window; current version ends `9999-12-31`. |
| `is_current` | Exactly one `TRUE` per natural key (enforced in app logic + **partial unique index**). |
| Change detection | `IS DISTINCT FROM` on category, subcategory, likes, discount, raw_price, category_avg_price. |

**Merge:** (1) Close current row when curated differs. (2) Insert new current if no active row exists for that natural key.

---

## 6. Key engineering decisions

- **Composite natural key** in SQL and DQ—not optional “nice to have.”
- **DB-enforced uniqueness** of current rows: `uq_dim_product_current_nk_source`.
- **Full curated snapshot** so category averages are correct; raw incremental still supports **lineage** and **object-store** exports.
- **DAG parse without DB secrets** — root logging uses `LOG_LEVEL` env only; tasks call `get_settings()` at runtime.
- **Retry policy** — exponential backoff + cap; raw insert idempotency via unique constraint + `ON CONFLICT DO NOTHING`.
- **Single source of truth** for feed names: `data_quality/constants.py` → `ALLOWED_SOURCE_SYSTEMS`.

---

## 7. Setup & execution

**Prerequisites:** Docker Compose v2; Python 3.10+ for scripts/tests.

1. Copy `.env.example` → `.env`; set **`POSTGRES_PASSWORD`** (and host if not localhost).
2. Start stack: `docker compose up -d postgres airflow-init airflow-scheduler airflow-webserver`
3. Seed OLTP from CSV (host → `localhost:5432`):

   `POSTGRES_PASSWORD=platform POSTGRES_HOST=localhost python scripts/load_oltp_from_csv.py`

4. UI: `http://localhost:8080` — trigger DAG **`product_dim_scd2_etl`**.

**Smoke (no Airflow):**  
`POSTGRES_PASSWORD=platform POSTGRES_HOST=localhost python scripts/run_pipeline_once.py`

**Upgrade existing DB** (add unique current index):  
`psql ... -f scripts/upgrade_dim_unique_index.sql`

**Tests / CI:** `pip install -r requirements.txt` → `POSTGRES_PASSWORD=dummy python -m pytest -q`  
(GitHub: `.github/workflows/ci.yml`)

---

## 8. Example pipeline run

| Task | Expected signal (first run) |
|------|-----------------------------|
| `validate_oltp_baseline` | Pass after seed. |
| `extract_incremental_*` | `rows_selected` ≈ full table; watermark → max `id`. |
| `load_shoes_seed_if_changed` | Reload or `shoes_file_unchanged` with `batch_id`. |
| `optional_export_raw_to_object_store` | `s3_export_skipped` or `s3_export_done` with row count. |
| `build_curated_snapshot` | Row count = sum of OLTP tables. |
| `validate_curated_staging` | Pass. |
| `merge_scd_type2` | Large `rows_inserted`, `rows_closed` often 0. |
| `validate_dim_invariants` | Pass. |

**Second run (unchanged data):** incremental extracts may be empty; SCD typically inserts/closes **0** — **idempotent**.

---

## 9. Why this matters

- **Interview signal:** You are showing **systems thinking**—orchestration, **incremental** correctness, **warehouse patterns** (SCD2), and **production hygiene** (constraints, DQ, observability), not a one-off notebook.
- **Business signal:** Stakeholders get **auditable history** (pricing, engagement proxies) and **trustable** current slices for reporting and ML features.
- **Operational signal:** Retries, idempotent landing, and **hard database constraints** reduce pager noise and prevent subtle dimension corruption—the kind of failure that is expensive at 2 a.m.

---

## License

Use freely for portfolio and learning.
