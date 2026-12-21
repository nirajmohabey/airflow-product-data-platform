-- psql quotes these as SQL literals. Bootstrap runs once on a new volume.
\getenv airflow_password AIRFLOW_DB_PASSWORD
\getenv platform_password PLATFORM_DB_PASSWORD
CREATE ROLE airflow LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD :'airflow_password';
CREATE ROLE platform LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD :'platform_password';
CREATE DATABASE airflow OWNER airflow;
REVOKE ALL ON DATABASE airflow FROM PUBLIC;
REVOKE ALL ON DATABASE commerce_dw FROM PUBLIC;
GRANT CONNECT ON DATABASE commerce_dw TO platform;
GRANT USAGE ON SCHEMA oltp, staging, dwh, meta TO platform;
GRANT SELECT, INSERT, TRUNCATE ON ALL TABLES IN SCHEMA oltp TO platform;
GRANT SELECT, INSERT ON ALL TABLES IN SCHEMA staging TO platform;
GRANT DELETE ON staging.stg_products_curated TO platform;
GRANT SELECT, INSERT, UPDATE ON dwh.dim_product, meta.source_watermark, meta.file_ingestion_ledger TO platform;
GRANT DELETE ON meta.file_ingestion_ledger TO platform;
GRANT USAGE ON SEQUENCE dwh.dim_product_product_sk_seq TO platform;
