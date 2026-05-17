-- ============================================================
-- FILE: snowflake_staging.sql
-- PURPOSE: Create GCS external stage, file format, and raw
--          staging table that mirrors the PySpark gold output:
--          gs://<bucket>/gold_data/final_big_table/versions/<tag>/
--
-- Datasets: Yelp (reviews + businesses) + NOAA Weather (CSV)
-- Final big table produced by: Spark_Code_Pipeline.py
-- ============================================================

-- ── Step 0: One-time account setup (run as ACCOUNTADMIN) ─────────────────────
USE ROLE ACCOUNTADMIN;

CREATE DATABASE IF NOT EXISTS MSBA405_DB;
CREATE SCHEMA  IF NOT EXISTS MSBA405_DB.RAW;
CREATE SCHEMA  IF NOT EXISTS MSBA405_DB.ANALYTICS;

CREATE WAREHOUSE IF NOT EXISTS MSBA405_WH
    WAREHOUSE_SIZE      = 'X-SMALL'
    AUTO_SUSPEND        = 60        -- suspend after 60s idle (saves free-trial credits)
    AUTO_RESUME         = TRUE
    INITIALLY_SUSPENDED = TRUE;

GRANT USAGE  ON WAREHOUSE MSBA405_WH  TO ROLE SYSADMIN;
GRANT ALL    ON DATABASE  MSBA405_DB  TO ROLE SYSADMIN;
USE ROLE SYSADMIN;

-- ── Step 1: GCS Storage Integration ──────────────────────────────────────────
-- Run once. After creation, run DESC INTEGRATION gcs_integration and copy
-- STORAGE_GCP_SERVICE_ACCOUNT → grant it roles/storage.objectAdmin in GCS IAM.
CREATE STORAGE INTEGRATION IF NOT EXISTS gcs_integration
    TYPE                      = EXTERNAL_STAGE
    STORAGE_PROVIDER          = 'GCS'
    ENABLED                   = TRUE
    STORAGE_ALLOWED_LOCATIONS = ('gcs://your-bucket-name/');

-- Inspect the Snowflake-managed SA to grant in GCS:
DESC INTEGRATION gcs_integration;

-- ── Step 2: Named external stage pointing at your GCS bucket root ─────────────
USE DATABASE MSBA405_DB;
USE SCHEMA   RAW;

CREATE OR REPLACE STAGE gcs_stage
    URL                 = 'gcs://your-bucket-name/'
    STORAGE_INTEGRATION = gcs_integration
    FILE_FORMAT         = (TYPE = PARQUET SNAPPY_COMPRESSION = TRUE);

-- ── Step 3: Parquet file format (matches PySpark Snappy Parquet output) ───────
CREATE OR REPLACE FILE FORMAT parquet_format
    TYPE               = PARQUET
    SNAPPY_COMPRESSION = TRUE;

-- ── Step 4: Staging table — exact column names from build_final_big_table() ───
--   Source file: Spark_Code_Pipeline.py → build_final_big_table()
--   GCS path   : gs://<bucket>/gold_data/final_big_table/versions/<tag>/
CREATE OR REPLACE TABLE STG_YELP_WEATHER (

    -- ── Review identifiers ───────────────────────────────────────────────────
    review_id               STRING,         -- unique review key (from Yelp JSON)
    business_id             STRING,         -- FK to Yelp business
    user_id                 STRING,         -- Yelp user (no user profile table in source)

    -- ── Date / time ──────────────────────────────────────────────────────────
    date                    DATE,           -- review date (filtered 2011–2021)
    review_year             INTEGER,        -- derived by PySpark: year(date)
    review_month            INTEGER,        -- derived by PySpark: month(date)
    review_day              INTEGER,        -- derived by PySpark: dayofmonth(date)

    -- ── Review engagement metrics ────────────────────────────────────────────
    review_stars            FLOAT,          -- 1–5 star rating given by reviewer
    useful                  INTEGER,        -- "useful" votes on the review
    funny                   INTEGER,        -- "funny" votes on the review
    cool                    INTEGER,        -- "cool" votes on the review
    text                    STRING,         -- full review text

    -- ── Business / location attributes (from Yelp business JSON) ─────────────
    business_name           STRING,
    address                 STRING,
    city                    STRING,         -- one of 9 cities in top_cities_list
    state                   STRING,
    postal_code             STRING,
    review_latitude         FLOAT,          -- aliased from business.latitude
    review_longitude        FLOAT,          -- aliased from business.longitude
    business_stars          FLOAT,          -- aggregate Yelp business rating
    business_review_count   INTEGER,

    -- ── VADER sentiment scores (computed by PySpark UDF) ─────────────────────
    sentiment_negative      FLOAT,          -- neg score  [0, 1]
    sentiment_neutral       FLOAT,          -- neu score  [0, 1]
    sentiment_positive      FLOAT,          -- pos score  [0, 1]
    sentiment_compound      FLOAT,          -- compound   [-1, 1]

    -- ── NOAA weather on the review date × city ────────────────────────────────
    weather_station_id      STRING,         -- NOAA STATION identifier
    weather_station_name    STRING,         -- NOAA NAME field
    weather_station_latitude  FLOAT,
    weather_station_longitude FLOAT,
    weather_prcp            FLOAT,          -- precipitation (inches)
    weather_tmax            FLOAT,          -- max temperature (tenths °C)
    weather_tmin            FLOAT,          -- min temperature (tenths °C)

    -- ── Pipeline audit ───────────────────────────────────────────────────────
    ingested_at             TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- ── Step 5: COPY the PySpark Parquet output into staging ──────────────────────
-- The Airflow DAG reads gs://<bucket>/gold_data/final_big_table/_LATEST to
-- dynamically resolve the versioned folder and injects it into this statement.
-- If running manually, replace <version_tag> with the folder name in GCS.
COPY INTO STG_YELP_WEATHER (
    review_id, business_id, user_id,
    date, review_year, review_month, review_day,
    review_stars, useful, funny, cool, text,
    business_name, address, city, state, postal_code,
    review_latitude, review_longitude, business_stars, business_review_count,
    sentiment_negative, sentiment_neutral, sentiment_positive, sentiment_compound,
    weather_station_id, weather_station_name,
    weather_station_latitude, weather_station_longitude,
    weather_prcp, weather_tmax, weather_tmin
)
FROM (
    SELECT
        $1:review_id::STRING,
        $1:business_id::STRING,
        $1:user_id::STRING,
        $1:date::DATE,
        $1:review_year::INTEGER,
        $1:review_month::INTEGER,
        $1:review_day::INTEGER,
        $1:review_stars::FLOAT,
        $1:useful::INTEGER,
        $1:funny::INTEGER,
        $1:cool::INTEGER,
        $1:text::STRING,
        $1:business_name::STRING,
        $1:address::STRING,
        $1:city::STRING,
        $1:state::STRING,
        $1:postal_code::STRING,
        $1:review_latitude::FLOAT,
        $1:review_longitude::FLOAT,
        $1:business_stars::FLOAT,
        $1:business_review_count::INTEGER,
        $1:sentiment_negative::FLOAT,
        $1:sentiment_neutral::FLOAT,
        $1:sentiment_positive::FLOAT,
        $1:sentiment_compound::FLOAT,
        $1:weather_station_id::STRING,
        $1:weather_station_name::STRING,
        $1:weather_station_latitude::FLOAT,
        $1:weather_station_longitude::FLOAT,
        $1:weather_prcp::FLOAT,
        $1:weather_tmax::FLOAT,
        $1:weather_tmin::FLOAT
    FROM @gcs_stage/gold_data/final_big_table/versions/<version_tag>/
)
FILE_FORMAT = (FORMAT_NAME = 'parquet_format')
ON_ERROR    = 'CONTINUE';   -- log bad rows; use ABORT_STATEMENT for strict mode

-- ── Step 6: Verify load ────────────────────────────────────────────────────────
SELECT COUNT(*) AS total_rows FROM STG_YELP_WEATHER;

SELECT
    MIN(date)        AS earliest_date,
    MAX(date)        AS latest_date,
    COUNT(DISTINCT city)        AS city_count,
    COUNT(DISTINCT business_id) AS business_count,
    AVG(sentiment_compound)     AS avg_sentiment
FROM STG_YELP_WEATHER;
