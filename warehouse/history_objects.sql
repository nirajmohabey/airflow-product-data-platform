-- Objects behind the version history and the incremental extract. Safe to run more than once.
-- New databases get them from docker/init/01_schema.sql. For an existing one, run as the table owner:
--   psql -h 127.0.0.1 -U postgres -d commerce_dw -f warehouse/history_objects.sql

-- Version windows are half-open: the start day counts and the end day does not. A version that is
-- replaced on the day it opened is never the answer for a day, so each day has one version.
CREATE OR REPLACE FUNCTION dwh.dim_product_as_of(day DATE)
RETURNS SETOF dwh.dim_product
LANGUAGE sql STABLE
AS $$
    SELECT * FROM dwh.dim_product
    WHERE effective_start_date <= day AND day < effective_end_date
$$;

-- The extract finds changed rows by updated_at, so an update has to move it.
CREATE OR REPLACE FUNCTION oltp.touch_updated_at() RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    NEW.updated_at := clock_timestamp();
    RETURN NEW;
END
$$;
CREATE OR REPLACE TRIGGER touch_updated_at BEFORE UPDATE ON oltp.accessories
    FOR EACH ROW EXECUTE FUNCTION oltp.touch_updated_at();
CREATE OR REPLACE TRIGGER touch_updated_at BEFORE UPDATE ON oltp.jewelry
    FOR EACH ROW EXECUTE FUNCTION oltp.touch_updated_at();
CREATE OR REPLACE TRIGGER touch_updated_at BEFORE UPDATE ON oltp.shoes
    FOR EACH ROW EXECUTE FUNCTION oltp.touch_updated_at();

-- An older watermark has no time yet. The epoch makes the next run extract every row once.
ALTER TABLE meta.source_watermark
    ADD COLUMN IF NOT EXISTS last_updated_at TIMESTAMPTZ NOT NULL DEFAULT 'epoch'::timestamptz;

CREATE INDEX IF NOT EXISTS idx_stg_raw_extracted ON staging.stg_products_raw (extracted_at);
CREATE INDEX IF NOT EXISTS idx_stg_curated_extracted ON staging.stg_products_curated (extracted_at);

-- The platform role deletes old staging batches. It exists only in the Docker setup.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'platform') THEN
        GRANT DELETE ON staging.stg_products_raw TO platform;
    END IF;
END
$$;
