# Commerce Product Data Platform

An Airflow DAG loads product changes into PostgreSQL. It checks the incoming rows and keeps a history of each product in `dwh.dim_product`.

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
| **Incremental OLTP** | High-water mark on `(updated_at, id)` per source (`meta.source_watermark`), so new and changed rows are both extracted. |
| **File feed** | Validate the complete shoes file before replacement. Reload on content changes or an undersized table. |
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

1. **Shoes file gate** validates the file after keeping the last row per ID. The default minimum is 10 unique products. Set `DQ_MIN_ROWS_SHOES` to the minimum expected from your feed. A short or malformed file leaves the existing data and ledger intact. An unchanged file can repair an undersized table.
2. **Baseline checks** verify the minimum row counts in all three OLTP tables after this repair opportunity.
3. **Parallel extract (accessories, jewelry)** — `WHERE (updated_at, id) > watermark` → `staging.stg_products_raw`. A trigger moves `updated_at` on every update; **`ON CONFLICT DO NOTHING`** on `(batch_id, source_system, product_nk)`; watermark updated in the **same transaction**. **`source_system` must equal `oltp_table`** (enforced in code).
4. **Optional S3 export** — If `S3_ENDPOINT_URL` + `AWS_ACCESS_KEY_ID` set, write this batch’s raw incremental rows to Parquet; otherwise skip with structured reason + `batch_id`.
5. **Curated snapshot** — Transactional delete+insert for `run_id`: full OLTP union + `AVG(raw_price) OVER (PARTITION BY category)`.
6. **Staging DQ** — Non-empty; no nulls on required fields; no duplicate `(product_nk, source_system)`; `source_system` ∈ allowed set (from `data_quality/constants.py`); **exact product and source key parity** with OLTP.
7. **SCD2 merge** — The full snapshot must match the current source keys inside the merge transaction. Missing products expire, changed products get a new version, and returning products open a new version. A partial feed must never be submitted as a full replacement.
8. **Warehouse DQ** — At most one current per `(product_nk, source_system)`; current rows use `effective_end_date = 9999-12-31`; **non-current rows must not** use open horizon; **start ≤ end** for all versions; versions of one product **never overlap**.
9. **Staging cleanup** — Batches older than `STAGING_RETENTION_DAYS` (7 by default) are deleted after a successful run.

---

## 5. SCD Type 2 explanation

| Element | Role |
|---------|------|
| `product_sk` | Surrogate key (`BIGSERIAL`). |
| `(product_nk, source_system)` | **Composite natural key**—avoids cross-feed ID collisions. |
| `effective_start_date` / `effective_end_date` | Version window; current version ends `9999-12-31`. The start day counts and the end day does not. Use `dwh.dim_product_as_of(day)`, which returns one version per product. |
| `is_current` | Exactly one `TRUE` per natural key (enforced in app logic + **partial unique index**). |
| Change detection | Compares category, subcategory, likes, discount and raw_price. |
| `category_avg_price` | **Type 1**: overwritten on current rows. One price change moves the average for a whole category, so tracking it would create a new version of every product in it. |

**Merge:** (1) Close current row when curated differs. (2) Insert new current if no active row exists for that natural key. (3) Refresh `category_avg_price` on current rows in place.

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

1. In a fresh checkout, run `python scripts/setup_local.py` once. This creates
   an ignored `.env` with separate random credentials. Keep it and resolved
   Compose settings private. For manual
   provisioning, fill every required value in `.env.example` with unique values.
2. Run `docker compose up -d --build postgres airflow-init airflow-scheduler airflow-dag-processor airflow-apiserver`.
   Rebuild after code changes outside the mounted DAG and data directories.
3. Once PostgreSQL is healthy, seed OLTP from CSV on the host:

   `python scripts/load_oltp_from_csv.py`

4. Open `http://127.0.0.1:8080`, sign in as `admin` using the generated
   `AIRFLOW_ADMIN_PASSWORD`, and trigger **`product_dim_scd2_etl`**.

Run `python scripts/run_pipeline_once.py` for a host smoke test without Airflow.

**Existing installations.** Back up data before upgrading. Initialization runs
only on a new PostgreSQL volume. Updating `.env` does not reset existing users.
Rotate both PostgreSQL logins, move cluster ownership off the old application
superuser and apply the role restrictions in `docker/init/02_airflow_meta.sql`.
Reset or disable the previous Airflow admin.
Use the table owner for `scripts/upgrade_dim_unique_index.sql`.

**Moving from Airflow 2.8 to 3.4.** Stop the old containers with
`docker compose down --remove-orphans`, which keeps the database volume. Add
`AIRFLOW_JWT_SECRET` to `.env` with a new random hex value, then run step 2.
`airflow-init` upgrades the metadata tables and keeps existing users.

**Optional S3 export.** MinIO no longer publishes container images, so the stack
does not include an object store. Create a `product-staging` bucket on AWS S3 or
another S3-compatible service, with a dedicated exporter user that has only the
policy in `docker/s3-export-policy.json`. Set the three `EXPORT_*` variables shown in
`.env.example` with that user's keys and recreate the Airflow containers.
Never give the exporter admin credentials. All host ports are bound to loopback.

**Tests / CI:** `pip install -r requirements.txt` → `POSTGRES_PASSWORD=dummy python -m pytest -q`  
(GitHub: `.github/workflows/ci.yml`)

---

## 8. Example pipeline run

| Task | Expected signal (first run) |
|------|-----------------------------|
| `validate_oltp_baseline` | Pass after seed. |
| `extract_incremental_*` | `rows_selected` ≈ full table; watermark → latest `updated_at`. |
| `load_shoes_seed_if_changed` | Reload or `shoes_file_unchanged` with `batch_id`. |
| `optional_export_raw_to_object_store` | `s3_export_skipped` or `s3_export_done` with row count. |
| `build_curated_snapshot` | Row count = sum of OLTP tables. |
| `validate_curated_staging` | Pass. |
| `merge_scd_type2` | Large `rows_inserted`, `rows_closed` often 0. |
| `validate_dim_invariants` | Pass. |
| `purge_old_staging` | 0 rows until batches pass the retention. |

**Existing database:** run `warehouse/history_objects.sql` once as the table owner. It adds the lookup function, the triggers and the new watermark column. The next extract then reads every row once.

**Known limit:** a source transaction that stays open while an extract runs can commit rows older than the watermark. The raw table misses those rows. The warehouse does not, because it compares the full source.

**Second run (unchanged data):** incremental extracts may be empty; SCD typically inserts/closes **0** — **idempotent**.

---

## 9. Why this matters

- **Interview signal:** You are showing **systems thinking**—orchestration, **incremental** correctness, **warehouse patterns** (SCD2), and **production hygiene** (constraints, DQ, observability), not a one-off notebook.
- **Business signal:** Stakeholders get **auditable history** (pricing, engagement proxies) and **trustable** current slices for reporting and ML features.
- **Operational signal:** Retries, idempotent landing, and **hard database constraints** reduce pager noise and prevent subtle dimension corruption—the kind of failure that is expensive at 2 a.m.

---

## License

Use freely for portfolio and learning.

### PostgreSQL regression checks

Run `python -m pytest -q` with an empty, disposable local database called `product_pipeline_test`. Set `PGDATABASE` to that name and provide `PGPORT`, `PGUSER` and `PGPASSWORD`. The integration test connects only to loopback and refuses an existing product schema. CI provisions PostgreSQL 17. The optional DAG import test also requires Airflow.
