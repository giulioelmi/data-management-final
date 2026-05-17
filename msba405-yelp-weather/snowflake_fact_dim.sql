-- ============================================================
-- FILE: snowflake_fact_dim.sql
-- PURPOSE: Normalize STG_YELP_WEATHER into a Snowflake star schema.
--
-- Star Schema:
--   DIM_DATE             — calendar grain (date)
--   DIM_BUSINESS         — Yelp restaurant grain (business_id)
--   DIM_WEATHER_STATION  — NOAA station grain (weather_station_id)
--   FACT_REVIEWS         — one row per review; measures + FK references
--
-- NOTE: user_id is kept as a degenerate dimension on the fact table
--       because no user-profile attributes are available in the source data.
-- ============================================================

USE DATABASE MSBA405_DB;
USE SCHEMA   ANALYTICS;

-- ============================================================
-- DIMENSION 1: DIM_DATE  (calendar grain)
-- ============================================================
CREATE OR REPLACE TABLE DIM_DATE AS
SELECT DISTINCT
    date                                                AS date_key,        -- PK
    date                                                AS full_date,
    review_year                                         AS year,
    review_month                                        AS month,
    review_day                                          AS day_of_month,
    QUARTER(date)                                       AS quarter,
    MONTHNAME(date)                                     AS month_name,
    DAYNAME(date)                                       AS day_name,
    DAYOFWEEK(date)                                     AS day_of_week_num,
    WEEKOFYEAR(date)                                    AS week_of_year,
    IFF(DAYOFWEEK(date) IN (1, 7), TRUE, FALSE)         AS is_weekend
FROM MSBA405_DB.RAW.STG_YELP_WEATHER
WHERE date IS NOT NULL;

-- ============================================================
-- DIMENSION 2: DIM_BUSINESS  (Yelp restaurant grain)
-- ============================================================
CREATE OR REPLACE TABLE DIM_BUSINESS AS
SELECT DISTINCT
    MD5(business_id)        AS business_sk,         -- surrogate key
    business_id             AS business_bk,         -- Yelp natural key
    business_name,
    address,
    city,
    state,
    postal_code,
    review_latitude         AS latitude,
    review_longitude        AS longitude,
    business_stars,
    business_review_count
FROM MSBA405_DB.RAW.STG_YELP_WEATHER
WHERE business_id IS NOT NULL;

-- ============================================================
-- DIMENSION 3: DIM_WEATHER_STATION  (NOAA station grain)
-- ============================================================
CREATE OR REPLACE TABLE DIM_WEATHER_STATION AS
SELECT DISTINCT
    MD5(weather_station_id)     AS station_sk,          -- surrogate key
    weather_station_id          AS station_bk,          -- NOAA STATION identifier
    weather_station_name,
    weather_station_latitude    AS latitude,
    weather_station_longitude   AS longitude
FROM MSBA405_DB.RAW.STG_YELP_WEATHER
WHERE weather_station_id IS NOT NULL;

-- ============================================================
-- FACT TABLE: FACT_REVIEWS  (one row per Yelp review)
-- ============================================================
--   Grain      : one review per (review_id)
--   Additive   : review_stars, useful, funny, cool,
--                sentiment_*, weather_prcp, weather_tmax, weather_tmin
--   Semi-additive: business_stars, business_review_count (snapshot)
--   Non-additive : sentiment ratios
-- ============================================================
CREATE OR REPLACE TABLE FACT_REVIEWS AS
SELECT
    -- ── Surrogate PK ───────────────────────────────────────────────────────
    MD5(s.review_id)            AS fact_sk,

    -- ── Foreign keys → dimension tables ────────────────────────────────────
    s.date                      AS date_key,            -- FK → DIM_DATE.date_key
    MD5(s.business_id)          AS business_sk,         -- FK → DIM_BUSINESS.business_sk
    MD5(s.weather_station_id)   AS station_sk,          -- FK → DIM_WEATHER_STATION.station_sk

    -- ── Degenerate dimensions (no dim table; low-cardinality context) ───────
    s.review_id,                                        -- natural key kept for traceability
    s.user_id,                                          -- no user profile table in source

    -- ── Review engagement measures (additive) ──────────────────────────────
    s.review_stars,
    s.useful,
    s.funny,
    s.cool,

    -- ── Review text (non-measure; kept for Tableau text analytics) ──────────
    s.text                      AS review_text,

    -- ── VADER sentiment scores (additive floats) ────────────────────────────
    s.sentiment_negative,
    s.sentiment_neutral,
    s.sentiment_positive,
    s.sentiment_compound,

    -- ── Weather measures on the review date × city (left-joined in PySpark) ─
    s.weather_prcp,
    s.weather_tmax,
    s.weather_tmin,

    -- ── Audit ───────────────────────────────────────────────────────────────
    CURRENT_TIMESTAMP()         AS inserted_at

FROM MSBA405_DB.RAW.STG_YELP_WEATHER s
WHERE s.review_id IS NOT NULL;

-- ============================================================
-- DATA QUALITY CHECKS
-- ============================================================

-- Row counts across all tables
SELECT 'FACT_REVIEWS'        AS table_name, COUNT(*) AS row_count FROM FACT_REVIEWS
UNION ALL
SELECT 'DIM_DATE',            COUNT(*) FROM DIM_DATE
UNION ALL
SELECT 'DIM_BUSINESS',        COUNT(*) FROM DIM_BUSINESS
UNION ALL
SELECT 'DIM_WEATHER_STATION', COUNT(*) FROM DIM_WEATHER_STATION;

-- RI check: orphaned date keys in fact (should be 0)
SELECT COUNT(*) AS orphan_dates
FROM FACT_REVIEWS f
LEFT JOIN DIM_DATE d ON f.date_key = d.date_key
WHERE d.date_key IS NULL;

-- RI check: orphaned business keys in fact (should be 0)
SELECT COUNT(*) AS orphan_businesses
FROM FACT_REVIEWS f
LEFT JOIN DIM_BUSINESS b ON f.business_sk = b.business_sk
WHERE b.business_sk IS NULL;

-- Sentiment sanity check: compound scores between -1 and 1
SELECT
    COUNT(*) FILTER (WHERE sentiment_compound < -1 OR sentiment_compound > 1) AS out_of_range_sentiment
FROM FACT_REVIEWS;

-- Sample star-schema join — validates FK chains for Tableau
SELECT
    d.year,
    d.month_name,
    b.city,
    b.state,
    b.business_name,
    AVG(f.review_stars)         AS avg_review_stars,
    AVG(f.sentiment_compound)   AS avg_sentiment,
    AVG(f.weather_tmax)         AS avg_tmax,
    SUM(f.useful)               AS total_useful_votes,
    COUNT(*)                    AS review_count
FROM FACT_REVIEWS      f
JOIN DIM_DATE          d ON f.date_key    = d.date_key
JOIN DIM_BUSINESS      b ON f.business_sk = b.business_sk
LEFT JOIN DIM_WEATHER_STATION ws ON f.station_sk = ws.station_sk
GROUP BY 1, 2, 3, 4, 5
ORDER BY d.year, d.month_name
LIMIT 20;
