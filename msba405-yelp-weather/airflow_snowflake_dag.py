"""
airflow_snowflake_dag.py
========================
MSBA 405 — Yelp + Weather: Full End-to-End Airflow Pipeline
Local Spark edition — Spark runs on your local machine via spark-submit.

Requires: Apache Airflow 3.1.3  (Python 3.13 support added in Airflow 3.1.0)

TWO-PHASE COMMIT DESIGN
  Spark writes data to GCS and marks it _PENDING (not _LATEST).
  Airflow loads Snowflake from the _PENDING path.
  Only after Snowflake confirms success does Airflow write _LATEST.

  If Snowflake fails:
    - All Snowflake analytics tables are dropped
    - The GCS versioned folder Spark just wrote is deleted
    - _PENDING is deleted
    - _LATEST is untouched — previous good version still live
    Result: GCS and Snowflake are always in sync. No orphaned data.

Pipeline steps:
  1.  pipeline_start
  2.  submit_spark_job            — spark-submit locally; writes _PENDING
  3.  read_pending_gcs_path       — reads _PENDING, pushes paths to XCom
  4.  truncate_staging
  5.  load_staging_from_gcs
  6.  [parallel] create_dim_*
  7.  create_fact_reviews
  8.  data_quality_checks
  9.  promote_to_latest           — writes _LATEST, deletes _PENDING (COMMIT)
  10. pipeline_end

  full_rollback (ONE_FAILED):
    - Drops all Snowflake analytics tables + truncates staging
    - Deletes the GCS versioned folder Spark wrote this run
    - Deletes _PENDING
    - _LATEST is untouched

IMPORTANT — 5 values to update before first run:
  GCS_BUCKET, GCP_PROJECT, PIPELINE_SCRIPT_PATH,
  GCS_CONNECTOR_JAR_PATH, GCP_KEYFILE_PATH
"""

from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.task.trigger_rule import TriggerRule

log = logging.getLogger(__name__)

# ══════════════════════════════════════════════════════════════════════════════
# CONFIGURATION — update all 5 values before your first run
# ══════════════════════════════════════════════════════════════════════════════

GCS_BUCKET  = "msba405-final-project"
GCP_PROJECT = "msba405-yelp-weather" 

PIPELINE_SCRIPT_PATH = "/mnt/c/Users/tirth/OneDrive/Desktop/msba405-yelp-weather/pipeline.py"

GCS_CONNECTOR_JAR_PATH = os.path.expanduser(
    "~/airflow_deps/gcs-connector-hadoop3-latest.jar"
)

GCP_KEYFILE_PATH = "/mnt/c/Users/tirth/OneDrive/Desktop/msba405-yelp-weather/msba405-yelp-weather.json"

SNOWFLAKE_CONN   = "snowflake_default"
SNOWFLAKE_DB     = "MSBA405_DB"
SNOWFLAKE_WH     = "MSBA405_WH"
RAW_SCHEMA       = "RAW"
ANALYTICS_SCHEMA = "ANALYTICS"

GCS_CONN       = "google_cloud_default"
PENDING_MARKER = "gold_data/final_big_table/_PENDING"
LATEST_MARKER  = "gold_data/final_big_table/_LATEST"

default_args = {
    "owner":            "msba405_team",
    "depends_on_past":  False,
    "retries":          1,
    "retry_delay":      timedelta(minutes=5),
    "email_on_failure": False,
}


# ══════════════════════════════════════════════════════════════════════════════
# TASK 1 — Local spark-submit
# ══════════════════════════════════════════════════════════════════════════════
SPARK_SUBMIT_CMD = f"""
set -euo pipefail

export GOOGLE_APPLICATION_CREDENTIALS="{GCP_KEYFILE_PATH}"

spark-submit \\
    --master local[*] \\
    --driver-memory 4g \\
    --executor-memory 4g \\
    --conf spark.driver.maxResultSize=2g \\
    --conf spark.sql.shuffle.partitions=8 \\
    --jars "{GCS_CONNECTOR_JAR_PATH}" \\
    --conf "spark.hadoop.fs.gs.impl=com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem" \\
    --conf "spark.hadoop.fs.AbstractFileSystem.gs.impl=com.google.cloud.hadoop.fs.gcs.GoogleHadoopAbstractFileSystem" \\
    --conf "spark.hadoop.google.cloud.auth.service.account.enable=true" \\
    --conf "spark.hadoop.google.cloud.auth.service.account.json.keyfile={GCP_KEYFILE_PATH}" \\
    "{PIPELINE_SCRIPT_PATH}" \\
    "{GCS_BUCKET}"
"""


# ══════════════════════════════════════════════════════════════════════════════
# TASK 2 — Read _PENDING marker written by Spark
# Pushes two XCom keys:
#   latest_relative_path  — relative path for COPY INTO @gcs_stage/<path>/
#   versioned_gcs_path    — full gs:// path used by rollback to delete the folder
# ══════════════════════════════════════════════════════════════════════════════
def read_pending_gcs_path(ti, **kwargs):
    hook    = GCSHook(gcp_conn_id=GCS_CONN)
    content = hook.download(
        bucket_name=GCS_BUCKET,
        object_name=PENDING_MARKER,
    ).decode("utf-8").strip()

    prefix        = f"gs://{GCS_BUCKET}/"
    relative_path = content.removeprefix(prefix).rstrip("/") + "/"

    ti.xcom_push(key="latest_relative_path", value=relative_path)
    ti.xcom_push(key="versioned_gcs_path", value=content.rstrip("/"))

    log.info("[read_pending] Relative path : %s", relative_path)
    log.info("[read_pending] Full GCS path : %s", content.rstrip("/"))


# ══════════════════════════════════════════════════════════════════════════════
# TASK 3 — Truncate staging
# ══════════════════════════════════════════════════════════════════════════════
TRUNCATE_STAGING_SQL = f"""
    USE WAREHOUSE {SNOWFLAKE_WH};
    USE DATABASE  {SNOWFLAKE_DB};
    USE SCHEMA    {RAW_SCHEMA};
    TRUNCATE TABLE IF EXISTS STG_YELP_WEATHER;
"""


# ══════════════════════════════════════════════════════════════════════════════
# TASK 4 — COPY versioned Parquet from GCS → STG_YELP_WEATHER
# PATTERN skips the 0-byte _SUCCESS marker file Spark writes.
# ══════════════════════════════════════════════════════════════════════════════
LOAD_STAGING_SQL = f"""
    USE WAREHOUSE {SNOWFLAKE_WH};
    USE DATABASE  {SNOWFLAKE_DB};
    USE SCHEMA    {RAW_SCHEMA};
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
            $1:review_id::STRING,           $1:business_id::STRING,
            $1:user_id::STRING,             $1:date::DATE,
            $1:review_year::INTEGER,        $1:review_month::INTEGER,
            $1:review_day::INTEGER,         $1:review_stars::FLOAT,
            $1:useful::INTEGER,             $1:funny::INTEGER,
            $1:cool::INTEGER,               $1:text::STRING,
            $1:business_name::STRING,       $1:address::STRING,
            $1:city::STRING,                $1:state::STRING,
            $1:postal_code::STRING,         $1:review_latitude::FLOAT,
            $1:review_longitude::FLOAT,     $1:business_stars::FLOAT,
            $1:business_review_count::INTEGER,
            $1:sentiment_negative::FLOAT,   $1:sentiment_neutral::FLOAT,
            $1:sentiment_positive::FLOAT,   $1:sentiment_compound::FLOAT,
            $1:weather_station_id::STRING,  $1:weather_station_name::STRING,
            $1:weather_station_latitude::FLOAT,
            $1:weather_station_longitude::FLOAT,
            $1:weather_prcp::FLOAT,         $1:weather_tmax::FLOAT,
            $1:weather_tmin::FLOAT
        FROM @gcs_stage/{{{{ ti.xcom_pull(task_ids='read_pending_gcs_path', key='latest_relative_path') }}}}
    )
    FILE_FORMAT = (FORMAT_NAME = 'parquet_format')
    PATTERN     = '.*\\.snappy\\.parquet'
    ON_ERROR    = 'ABORT_STATEMENT';
"""


# ══════════════════════════════════════════════════════════════════════════════
# TASKS 5a/b/c — Dimension tables (parallel)
# ══════════════════════════════════════════════════════════════════════════════
CREATE_DIM_DATE_SQL = f"""
    USE WAREHOUSE {SNOWFLAKE_WH};
    USE DATABASE  {SNOWFLAKE_DB};
    USE SCHEMA    {ANALYTICS_SCHEMA};
    CREATE OR REPLACE TABLE DIM_DATE AS
    SELECT DISTINCT
        date                                            AS date_key,
        date                                            AS full_date,
        review_year                                     AS year,
        review_month                                    AS month,
        review_day                                      AS day_of_month,
        QUARTER(date)                                   AS quarter,
        MONTHNAME(date)                                 AS month_name,
        DAYNAME(date)                                   AS day_name,
        DAYOFWEEK(date)                                 AS day_of_week_num,
        WEEKOFYEAR(date)                                AS week_of_year,
        IFF(DAYOFWEEK(date) IN (1, 7), TRUE, FALSE)     AS is_weekend
    FROM {SNOWFLAKE_DB}.{RAW_SCHEMA}.STG_YELP_WEATHER
    WHERE date IS NOT NULL;
"""

CREATE_DIM_BUSINESS_SQL = f"""
    USE WAREHOUSE {SNOWFLAKE_WH};
    USE DATABASE  {SNOWFLAKE_DB};
    USE SCHEMA    {ANALYTICS_SCHEMA};
    CREATE OR REPLACE TABLE DIM_BUSINESS AS
    SELECT DISTINCT
        MD5(business_id)        AS business_sk,
        business_id             AS business_bk,
        business_name,
        address,
        city,
        state,
        postal_code,
        review_latitude         AS latitude,
        review_longitude        AS longitude,
        business_stars,
        business_review_count
    FROM {SNOWFLAKE_DB}.{RAW_SCHEMA}.STG_YELP_WEATHER
    WHERE business_id IS NOT NULL;
"""

CREATE_DIM_WEATHER_STATION_SQL = f"""
    USE WAREHOUSE {SNOWFLAKE_WH};
    USE DATABASE  {SNOWFLAKE_DB};
    USE SCHEMA    {ANALYTICS_SCHEMA};
    CREATE OR REPLACE TABLE DIM_WEATHER_STATION AS
    SELECT DISTINCT
        MD5(weather_station_id)     AS station_sk,
        weather_station_id          AS station_bk,
        weather_station_name,
        weather_station_latitude    AS latitude,
        weather_station_longitude   AS longitude
    FROM {SNOWFLAKE_DB}.{RAW_SCHEMA}.STG_YELP_WEATHER
    WHERE weather_station_id IS NOT NULL;
"""


# ══════════════════════════════════════════════════════════════════════════════
# TASK 6 — FACT_REVIEWS
# ══════════════════════════════════════════════════════════════════════════════
CREATE_FACT_REVIEWS_SQL = f"""
    USE WAREHOUSE {SNOWFLAKE_WH};
    USE DATABASE  {SNOWFLAKE_DB};
    USE SCHEMA    {ANALYTICS_SCHEMA};
    CREATE OR REPLACE TABLE FACT_REVIEWS AS
    SELECT
        MD5(s.review_id)            AS fact_sk,
        s.date                      AS date_key,
        MD5(s.business_id)          AS business_sk,
        MD5(s.weather_station_id)   AS station_sk,
        s.review_id,
        s.user_id,
        s.review_stars,
        s.useful,
        s.funny,
        s.cool,
        s.text                      AS review_text,
        s.sentiment_negative,
        s.sentiment_neutral,
        s.sentiment_positive,
        s.sentiment_compound,
        s.weather_prcp,
        s.weather_tmax,
        s.weather_tmin,
        CURRENT_TIMESTAMP()         AS inserted_at
    FROM {SNOWFLAKE_DB}.{RAW_SCHEMA}.STG_YELP_WEATHER s
    WHERE s.review_id IS NOT NULL;
"""


# ══════════════════════════════════════════════════════════════════════════════
# TASK 7 — Data quality checks
# ══════════════════════════════════════════════════════════════════════════════
def run_data_quality_checks(**kwargs):
    hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN)

    checks = {
        "orphan_dates": f"""
            SELECT COUNT(*) FROM {SNOWFLAKE_DB}.{ANALYTICS_SCHEMA}.FACT_REVIEWS f
            LEFT JOIN {SNOWFLAKE_DB}.{ANALYTICS_SCHEMA}.DIM_DATE d ON f.date_key = d.date_key
            WHERE d.date_key IS NULL
        """,
        "orphan_businesses": f"""
            SELECT COUNT(*) FROM {SNOWFLAKE_DB}.{ANALYTICS_SCHEMA}.FACT_REVIEWS f
            LEFT JOIN {SNOWFLAKE_DB}.{ANALYTICS_SCHEMA}.DIM_BUSINESS b ON f.business_sk = b.business_sk
            WHERE b.business_sk IS NULL
        """,
        "out_of_range_sentiment": f"""
            SELECT COUNT(*) FROM {SNOWFLAKE_DB}.{ANALYTICS_SCHEMA}.FACT_REVIEWS
            WHERE sentiment_compound < -1 OR sentiment_compound > 1
        """,
        "zero_fact_rows": f"""
            SELECT COUNT(*) FROM {SNOWFLAKE_DB}.{ANALYTICS_SCHEMA}.FACT_REVIEWS
        """,
    }

    results = {k: int(hook.get_records(sql)[0][0]) for k, sql in checks.items()}
    for k, v in results.items():
        log.info("[DQ] %s = %d", k, v)

    failures = []
    if results["orphan_dates"]           > 0: failures.append(f"orphan_dates={results['orphan_dates']}")
    if results["orphan_businesses"]      > 0: failures.append(f"orphan_businesses={results['orphan_businesses']}")
    if results["out_of_range_sentiment"] > 0: failures.append(f"out_of_range_sentiment={results['out_of_range_sentiment']}")
    if results["zero_fact_rows"]        == 0: failures.append("FACT_REVIEWS has 0 rows")

    if failures:
        raise ValueError(
            f"[DATA QUALITY FAILED] {len(failures)} check(s) failed:\n"
            + "\n".join(f"  - {f}" for f in failures)
        )
    log.info("[DQ] All checks passed. FACT_REVIEWS has %d rows.", results["zero_fact_rows"])


# ══════════════════════════════════════════════════════════════════════════════
# TASK 8 — Promote _PENDING to _LATEST (the two-phase commit point)
# Only runs after ALL tasks above succeed.
# ══════════════════════════════════════════════════════════════════════════════
def promote_to_latest(ti, **kwargs):
    """
    Writes _LATEST then deletes _PENDING.
    This is the commit point — GCS and Snowflake are now confirmed in sync.
    """
    versioned_gcs_path = ti.xcom_pull(
        task_ids="read_pending_gcs_path",
        key="versioned_gcs_path",
    )

    if not versioned_gcs_path:
        raise ValueError(
            "[promote_to_latest] No versioned_gcs_path in XCom. "
            "Cannot promote _PENDING to _LATEST."
        )

    hook = GCSHook(gcp_conn_id=GCS_CONN)

    # Write _LATEST
    hook.upload(
        bucket_name=GCS_BUCKET,
        object_name=LATEST_MARKER,
        data=versioned_gcs_path.encode("utf-8"),
        mime_type="text/plain",
    )
    log.info("[promote_to_latest] _LATEST written → %s", versioned_gcs_path)

    # Delete _PENDING — it has served its purpose
    try:
        hook.delete(bucket_name=GCS_BUCKET, object_name=PENDING_MARKER)
        log.info("[promote_to_latest] _PENDING deleted")
    except Exception as e:
        log.warning("[promote_to_latest] Could not delete _PENDING: %s", str(e))

    try:
        hook.delete(
            bucket_name=GCS_BUCKET,
            object_name="gold_data/final_big_table/_PENDING_METADATA",
        )
    except Exception:
        pass

    log.info("[promote_to_latest] Two-phase commit complete. GCS and Snowflake are in sync.")


# ══════════════════════════════════════════════════════════════════════════════
# FULL ROLLBACK — fires on TriggerRule.ONE_FAILED
#
# Does three things:
#   1. Drops all Snowflake analytics tables + truncates staging
#   2. Deletes the GCS versioned folder Spark wrote this run
#   3. Deletes _PENDING
#
# _LATEST is NOT touched — it still points at the last good version.
# ══════════════════════════════════════════════════════════════════════════════
def perform_full_rollback(ti, **kwargs):
    log.info("[rollback] Starting full rollback — Snowflake + GCS")

    # ── Step 1: Snowflake rollback ────────────────────────────────────────────
    try:
        sf_hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN)
        sf_hook.run(f"""
            USE WAREHOUSE {SNOWFLAKE_WH};
            USE DATABASE  {SNOWFLAKE_DB};
            USE SCHEMA    {ANALYTICS_SCHEMA};
            DROP TABLE IF EXISTS FACT_REVIEWS;
            DROP TABLE IF EXISTS DIM_DATE;
            DROP TABLE IF EXISTS DIM_BUSINESS;
            DROP TABLE IF EXISTS DIM_WEATHER_STATION;
            USE SCHEMA {RAW_SCHEMA};
            TRUNCATE TABLE IF EXISTS STG_YELP_WEATHER;
        """)
        log.info("[rollback] Snowflake tables dropped and staging truncated")
    except Exception as e:
        log.error("[rollback] Snowflake rollback error: %s", str(e))

    # ── Step 2: Delete GCS versioned folder ──────────────────────────────────
    versioned_gcs_path = ti.xcom_pull(
        task_ids="read_pending_gcs_path",
        key="versioned_gcs_path",
    )

    if not versioned_gcs_path:
        log.info(
            "[rollback] No versioned_gcs_path in XCom — Spark may have failed "
            "before writing _PENDING. Skipping GCS folder deletion."
        )
    else:
        try:
            gcs_hook = GCSHook(gcp_conn_id=GCS_CONN)
            prefix   = versioned_gcs_path.replace(f"gs://{GCS_BUCKET}/", "").rstrip("/")
            objects  = gcs_hook.list(bucket_name=GCS_BUCKET, prefix=prefix + "/")

            if objects:
                for obj in objects:
                    gcs_hook.delete(bucket_name=GCS_BUCKET, object_name=obj)
                log.info(
                    "[rollback] Deleted %d objects from: %s",
                    len(objects), versioned_gcs_path,
                )
            else:
                log.info(
                    "[rollback] GCS folder already empty or missing: %s",
                    versioned_gcs_path,
                )
        except Exception as e:
            log.error("[rollback] GCS folder deletion failed: %s", str(e))

    # ── Step 3: Delete _PENDING ───────────────────────────────────────────────
    try:
        gcs_hook = GCSHook(gcp_conn_id=GCS_CONN)
        gcs_hook.delete(bucket_name=GCS_BUCKET, object_name=PENDING_MARKER)
        log.info("[rollback] _PENDING deleted")
    except Exception:
        log.info("[rollback] _PENDING not found — skipping")

    try:
        gcs_hook = GCSHook(gcp_conn_id=GCS_CONN)
        gcs_hook.delete(
            bucket_name=GCS_BUCKET,
            object_name="gold_data/final_big_table/_PENDING_METADATA",
        )
    except Exception:
        pass

    log.info(
        "[rollback] Done. _LATEST still points at the last successfully loaded version."
    )


# ══════════════════════════════════════════════════════════════════════════════
# DAG
# ══════════════════════════════════════════════════════════════════════════════
with DAG(
    dag_id="msba405_yelp_weather_snowflake",
    description=(
        "MSBA405 End-to-End Pipeline: Local Spark → GCS → Snowflake. "
        "Two-phase commit: _LATEST only written after Snowflake success. "
        "Rollback drops Snowflake tables AND deletes GCS versioned folder."
    ),
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    default_args=default_args,
    tags=["msba405", "snowflake", "yelp", "weather", "local-spark"],
    doc_md=__doc__,
) as dag:

    start = EmptyOperator(task_id="pipeline_start")
    end   = EmptyOperator(task_id="pipeline_end", trigger_rule=TriggerRule.ALL_SUCCESS)

    submit_spark = BashOperator(
        task_id="submit_spark_job",
        bash_command=SPARK_SUBMIT_CMD,
        execution_timeout=timedelta(hours=3),
    )

    read_pending = PythonOperator(
        task_id="read_pending_gcs_path",
        python_callable=read_pending_gcs_path,
    )

    truncate_staging = SQLExecuteQueryOperator(
        task_id="truncate_staging",
        conn_id=SNOWFLAKE_CONN,
        sql=TRUNCATE_STAGING_SQL,
    )

    load_staging = SQLExecuteQueryOperator(
        task_id="load_staging_from_gcs",
        conn_id=SNOWFLAKE_CONN,
        sql=LOAD_STAGING_SQL,
    )

    create_dim_date = SQLExecuteQueryOperator(
        task_id="create_dim_date",
        conn_id=SNOWFLAKE_CONN,
        sql=CREATE_DIM_DATE_SQL,
    )

    create_dim_business = SQLExecuteQueryOperator(
        task_id="create_dim_business",
        conn_id=SNOWFLAKE_CONN,
        sql=CREATE_DIM_BUSINESS_SQL,
    )

    create_dim_weather_station = SQLExecuteQueryOperator(
        task_id="create_dim_weather_station",
        conn_id=SNOWFLAKE_CONN,
        sql=CREATE_DIM_WEATHER_STATION_SQL,
    )

    create_fact = SQLExecuteQueryOperator(
        task_id="create_fact_reviews",
        conn_id=SNOWFLAKE_CONN,
        sql=CREATE_FACT_REVIEWS_SQL,
    )

    dq_checks = PythonOperator(
        task_id="data_quality_checks",
        python_callable=run_data_quality_checks,
    )

    promote = PythonOperator(
        task_id="promote_to_latest",
        python_callable=promote_to_latest,
    )

    full_rollback = PythonOperator(
        task_id="full_rollback",
        python_callable=perform_full_rollback,
        trigger_rule=TriggerRule.ONE_FAILED,
    )

    # ── Dependency graph ──────────────────────────────────────────────────────
    #
    #  pipeline_start
    #       │
    #  submit_spark_job       ← writes _PENDING (NOT _LATEST)
    #       │
    #  read_pending_gcs_path  ← reads _PENDING, pushes two XCom keys
    #       │
    #  truncate_staging
    #       │
    #  load_staging_from_gcs
    #       │
    #  ┌────┼──────────────────────────────────┐
    # dim_date  dim_business  dim_weather_station
    #  └────┼──────────────────────────────────┘
    #       │
    #  create_fact_reviews
    #       │
    #  data_quality_checks
    #       │
    #  promote_to_latest      ← COMMIT POINT: writes _LATEST, deletes _PENDING
    #       │
    #  pipeline_end
    #
    #  full_rollback ← ONE_FAILED from all tasks below read_pending
    #    drops Snowflake, deletes GCS versioned folder, deletes _PENDING

    rollback_watched_tasks = [
        truncate_staging, load_staging,
        create_dim_date, create_dim_business, create_dim_weather_station,
        create_fact, dq_checks, promote,
    ]

    (
        start
        >> submit_spark
        >> read_pending
        >> truncate_staging
        >> load_staging
        >> [create_dim_date, create_dim_business, create_dim_weather_station]
        >> create_fact
        >> dq_checks
        >> promote
        >> end
    )

    for task in rollback_watched_tasks:
        task >> full_rollback
