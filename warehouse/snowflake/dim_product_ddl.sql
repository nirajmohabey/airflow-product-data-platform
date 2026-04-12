-- Snowflake-native equivalent of dwh.dim_product (portfolio / migration reference).
-- Natural key for SCD2 is (PRODUCT_NK, SOURCE_SYSTEM)—mirror the Postgres merge predicates.
-- Adjust database/schema identifiers for your account.

CREATE SCHEMA IF NOT EXISTS DWH;

CREATE OR REPLACE TABLE DWH.DIM_PRODUCT (
    PRODUCT_SK            NUMBER IDENTITY(1,1),
    PRODUCT_NK              NUMBER NOT NULL,
    CATEGORY                VARCHAR NOT NULL,
    SUBCATEGORY             VARCHAR,
    LIKES_COUNT             NUMBER NOT NULL,
    DISCOUNT                NUMBER(10,2) NOT NULL,
    RAW_PRICE               NUMBER(14,2) NOT NULL,
    CATEGORY_AVG_PRICE      NUMBER(14,2) NOT NULL,
    SOURCE_SYSTEM           VARCHAR NOT NULL,
    EFFECTIVE_START_DATE    DATE NOT NULL,
    EFFECTIVE_END_DATE      DATE NOT NULL,
    IS_CURRENT              BOOLEAN NOT NULL DEFAULT TRUE,
    ROW_HASH                VARCHAR,
    CREATED_AT              TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    UPDATED_AT              TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    PRIMARY KEY (PRODUCT_SK)
);

-- Consider SEARCH OPTIMIZATION or clustering keys on (PRODUCT_NK) for large volumes.
