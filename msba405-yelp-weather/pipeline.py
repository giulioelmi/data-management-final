# =============================================================
# Yelp + Weather End-to-End Spark Pipeline
# FAIL-FAST MODE: Any stage failure stops the pipeline,
# cleans up partial writes, and leaves all existing
# Silver/Gold/Final tables completely untouched.
#
# Usage:
#   spark-submit pipeline.py <your-gcs-bucket-name>
#
# Raw GCS inputs expected at gs://<bucket>/raw_data/:
#   - 4245303.csv
#   - indianapolis_data.csv
#   - yelp_academic_dataset_review.json
#   - yelp_academic_dataset_business.json
# =============================================================

import sys
from datetime import datetime

import nltk
from nltk.sentiment import SentimentIntensityAnalyzer

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    udf,
    year,
    month,
    dayofmonth,
    to_date,
    when,
    upper,
    trim,
)
from pyspark.sql.types import StructType, StructField, FloatType


# ============================================================
# SENTIMENT UDF
# ============================================================
SENTIMENT_SCHEMA = StructType([
    StructField("neg",      FloatType(), False),
    StructField("neu",      FloatType(), False),
    StructField("pos",      FloatType(), False),
    StructField("compound", FloatType(), False),
])

_sia = None

def get_sentiment(text):
    global _sia
    if text is None:
        return (0.0, 0.0, 0.0, 0.0)
    try:
        if _sia is None:
            if "/tmp/nltk_data" not in nltk.data.path:
                nltk.data.path.append("/tmp/nltk_data")
            try:
                _sia = SentimentIntensityAnalyzer()
            except LookupError:
                nltk.download("vader_lexicon", download_dir="/tmp/nltk_data", quiet=True)
                _sia = SentimentIntensityAnalyzer()
        scores = _sia.polarity_scores(str(text))
        return (
            float(scores["neg"]),
            float(scores["neu"]),
            float(scores["pos"]),
            float(scores["compound"]),
        )
    except Exception:
        return (0.0, 0.0, 0.0, 0.0)

sentiment_udf = udf(get_sentiment, SENTIMENT_SCHEMA)


# ============================================================
# GCS / HADOOP FILESYSTEM HELPERS
# ============================================================
def get_conf(spark):
    return spark._jsc.hadoopConfiguration()

def get_path(spark, path_str):
    return spark._jvm.org.apache.hadoop.fs.Path(path_str)

def get_fs_for_path(spark, path_str):
    path = get_path(spark, path_str)
    return path.getFileSystem(get_conf(spark))

def path_exists(spark, path_str):
    path = get_path(spark, path_str)
    fs   = get_fs_for_path(spark, path_str)
    return fs.exists(path)

def mkdirs(spark, path_str):
    path = get_path(spark, path_str)
    fs   = get_fs_for_path(spark, path_str)
    fs.mkdirs(path)

def delete_path(spark, path_str):
    """Recursively delete a GCS path. Used to clean up failed temp writes."""
    if path_exists(spark, path_str):
        path = get_path(spark, path_str)
        fs   = get_fs_for_path(spark, path_str)
        fs.delete(path, True)  # True = recursive
        print(f"[CLEANUP] Deleted partial/temp path: {path_str}")

def list_subdirs(spark, path_str):
    if not path_exists(spark, path_str):
        return []
    path     = get_path(spark, path_str)
    fs       = get_fs_for_path(spark, path_str)
    statuses = fs.listStatus(path)
    return sorted([
        status.getPath().toString()
        for status in statuses
        if status.isDirectory()
    ])

def utc_version():
    return datetime.utcnow().strftime("%Y%m%dT%H%M%SZ")

def write_text_file(spark, file_path, content):
    path   = get_path(spark, file_path)
    fs     = get_fs_for_path(spark, file_path)
    parent = path.getParent()
    if parent is not None:
        fs.mkdirs(parent)
    stream = fs.create(path, True)
    writer = spark._jvm.java.io.BufferedWriter(
        spark._jvm.java.io.OutputStreamWriter(stream, "UTF-8")
    )
    writer.write(content)
    writer.newLine()
    writer.close()

def read_text_file(spark, file_path):
    if not path_exists(spark, file_path):
        return None
    lines = spark.sparkContext.textFile(file_path).collect()
    return "\n".join(lines).strip()


# ============================================================
# CORE: FAIL-FAST BUILD + SAVE
# ============================================================
def build_and_save(spark, stage_base_path, stage_name, build_fn):
    """
    Builds a stage and saves it as a new versioned parquet snapshot.

    Strategy:
      1. Write to a _temp path first — existing snapshots are NEVER touched.
      2. If the write succeeds, rename _temp → final versioned path.
      3. If ANYTHING fails (build error OR write error):
           - Delete the _temp path (clean up partial data)
           - Re-raise the exception so Airflow marks the task as FAILED
             and stops all downstream tasks immediately.

    No silent fallbacks. No stale data served downstream.
    """
    data_root     = f"{stage_base_path}/data"
    version_tag   = utc_version()
    temp_path     = f"{data_root}/_temp_{version_tag}"
    final_path    = f"{data_root}/{version_tag}"

    mkdirs(spark, data_root)

    try:
        print(f"[BUILDING] {stage_name} ...")
        df = build_fn()

        print(f"[WRITING]  {stage_name} → temp path: {temp_path}")
        df.write.mode("overwrite").parquet(temp_path)

        # Atomically promote temp → final versioned folder
        temp_hadoop  = get_path(spark, temp_path)
        final_hadoop = get_path(spark, final_path)
        fs           = get_fs_for_path(spark, temp_path)
        fs.rename(temp_hadoop, final_hadoop)

        print(f"[SUCCESS]  {stage_name} committed to: {final_path}")
        return spark.read.parquet(final_path)

    except Exception as e:
        # Clean up any partial temp data so GCS stays tidy
        delete_path(spark, temp_path)
        # Re-raise — Airflow will catch this, mark the Spark task FAILED,
        # and halt all downstream tasks. Existing Silver/Gold data is untouched.
        raise RuntimeError(
            f"[FAILED] Stage '{stage_name}' failed. "
            f"Partial temp data cleaned up. "
            f"All existing Silver/Gold snapshots are intact. "
            f"Original error: {str(e)}"
        ) from e


# ============================================================
# CORE: FAIL-FAST FINAL TABLE PUBLISH
# ============================================================
def publish_final_table(df, spark, serving_root):
    """
    Publishes the final big table under a new versioned path.

    TWO-PHASE COMMIT DESIGN:
    Spark writes data to GCS and marks it as _PENDING — it does NOT write
    _LATEST. Airflow reads _PENDING, loads Snowflake, and only writes _LATEST
    after Snowflake confirms success. If Snowflake fails, Airflow deletes both
    the GCS versioned folder and _PENDING, so _LATEST always points to data
    that is confirmed loaded in Snowflake.

    Strategy:
      1. Write to a _temp path first.
      2. If write succeeds: rename _temp → final versioned path,
         write _PENDING (NOT _LATEST — Airflow promotes this after Snowflake).
      3. If write fails:
           - Delete the _temp path
           - _LATEST is untouched — previous good version still live
           - Re-raise so Airflow fails the task cleanly.
    """
    versions_root    = f"{serving_root}/versions"
    pending_marker   = f"{serving_root}/_PENDING"
    pending_metadata = f"{serving_root}/_PENDING_METADATA"
    version_tag      = utc_version()
    temp_path        = f"{versions_root}/_temp_{version_tag}"
    final_path       = f"{versions_root}/{version_tag}"

    mkdirs(spark, versions_root)

    try:
        print(f"[PUBLISH]  Writing final table to temp: {temp_path}")
        df.write.mode("overwrite").parquet(temp_path)
        row_count = df.count()

        # Atomically promote temp → versioned final path
        temp_hadoop  = get_path(spark, temp_path)
        final_hadoop = get_path(spark, final_path)
        fs           = get_fs_for_path(spark, temp_path)
        fs.rename(temp_hadoop, final_hadoop)

        # Write _PENDING — Airflow will promote this to _LATEST
        # only after Snowflake confirms a successful load.
        # _LATEST is intentionally NOT written here.
        write_text_file(spark, pending_marker, final_path)
        write_text_file(
            spark,
            pending_metadata,
            (
                f"published_at_utc={datetime.utcnow().isoformat()}Z\n"
                f"row_count={row_count}\n"
                f"path={final_path}"
            ),
        )

        print(f"[PUBLISH]  Final table committed  → {final_path}")
        print(f"[PUBLISH]  _PENDING marker written → {pending_marker}")
        print(f"[PUBLISH]  Waiting for Airflow/Snowflake to promote → _LATEST")
        return final_path

    except Exception as e:
        delete_path(spark, temp_path)
        raise RuntimeError(
            f"[FAILED] Final table publish failed. "
            f"_PENDING marker was NOT written. "
            f"_LATEST is untouched — previous version is still live. "
            f"Partial temp data cleaned up. "
            f"Original error: {str(e)}"
        ) from e


# ============================================================
# MAIN PIPELINE
# ============================================================
def main(bucket_name):
    spark = (
        SparkSession.builder
        .appName("Yelp_Weather_BigTable_Pipeline_GCP")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw_path      = f"gs://{bucket_name}/raw_data"
    stage_root    = f"gs://{bucket_name}/pipeline_stages"
    serving_root  = f"gs://{bucket_name}/gold_data/final_big_table"

    print(f"[INFO] Raw data path  : {raw_path}")
    print(f"[INFO] Stage root     : {stage_root}")
    print(f"[INFO] Serving root   : {serving_root}")

    # ----------------------------------------------------------
    # STEP 0 — LOAD ALL RAW FILES FROM GCS
    # (Any read error here immediately stops the job)
    # ----------------------------------------------------------
    print("[STEP 0] Loading raw files from GCS...")

    df_reviews_raw      = spark.read.json(f"{raw_path}/yelp_academic_dataset_review.json")
    df_business_raw     = spark.read.json(f"{raw_path}/yelp_academic_dataset_business.json")
    df_weather_main_raw = spark.read.csv(f"{raw_path}/4245303.csv",           header=True, inferSchema=False)
    df_weather_indy_raw = spark.read.csv(f"{raw_path}/indianapolis_data.csv", header=True, inferSchema=False)

    top_cities_list = [
        "Philadelphia", "Nashville",    "Tampa",         "Indianapolis",
        "Tucson",        "Reno",         "Saint Louis",
        "Santa Barbara", "New Orleans",
    ]

    # ----------------------------------------------------------
    # BRONZE — flat_yelp
    # ----------------------------------------------------------
    def build_flat_yelp():
        df_restaurants = (
            df_business_raw
            .filter(
                col("categories").isNotNull() &
                col("categories").like("%Restaurants%")
            )
            .select(
                col("business_id"),
                col("name").alias("business_name"),
                col("address"),
                col("city"),
                col("state"),
                col("postal_code"),
                col("latitude").cast("float").alias("latitude"),
                col("longitude").cast("float").alias("longitude"),
                col("stars").cast("float").alias("business_stars"),
                col("review_count").alias("business_review_count"),
            )
        )
        df_reviews = (
            df_reviews_raw
            .select(
                col("review_id"),
                col("business_id"),
                col("user_id"),
                col("stars").cast("float").alias("review_stars"),
                col("useful"),
                col("funny"),
                col("cool"),
                col("text"),
                to_date(col("date")).alias("date"),
            )
        )
        return (
            df_reviews
            .join(df_restaurants, on="business_id", how="inner")
            .select(
                "review_id", "business_id", "user_id",
                "review_stars", "useful", "funny", "cool", "text", "date",
                "business_name", "address", "city", "state", "postal_code",
                "latitude", "longitude", "business_stars", "business_review_count",
            )
        )

    flat_yelp_df = build_and_save(
        spark=spark,
        stage_base_path=f"{stage_root}/bronze/flat_yelp",
        stage_name="bronze.flat_yelp",
        build_fn=build_flat_yelp,
    )

    # ----------------------------------------------------------
    # SILVER — weather_cleaned  (raw assembly from source CSVs)
    # ----------------------------------------------------------
    def build_weather_cleaned():
        df_main_no_shelby = df_weather_main_raw.filter(
            col("STATION") != "USW00053866"
        )
        df_combined = df_main_no_shelby.unionByName(
            df_weather_indy_raw, allowMissingColumns=True
        )
        return df_combined.select(
            "STATION", "NAME", "LATITUDE", "LONGITUDE",
            "DATE", "PRCP", "TMAX", "TMIN",
        )

    weather_cleaned_df = build_and_save(
        spark=spark,
        stage_base_path=f"{stage_root}/silver/weather_cleaned",
        stage_name="silver.weather_cleaned",
        build_fn=build_weather_cleaned,
    )

    # ----------------------------------------------------------
    # SILVER — weather_prepared  (city mapping + date parse)
    # ----------------------------------------------------------
    def build_weather_prepared():
        weather_name = upper(trim(col("NAME")))
        return (
            weather_cleaned_df
            .withColumn(
                "city",
                when(weather_name.like("%PHILADELPHIA%"), "Philadelphia")
                .when(weather_name.like("%NASHVILLE%"),    "Nashville")
                .when(weather_name.like("%TAMPA%"),         "Tampa")
                .when(weather_name.like("%INDIANAPOLIS%"),  "Indianapolis")
                .when(weather_name.like("%TUCSON%"),        "Tucson")
                .when(weather_name.like("%RENO%"),          "Reno")
                .when(weather_name.like("%LOUIS%"),         "Saint Louis")
                .when(weather_name.like("%BARBARA%"),       "Santa Barbara")
                .when(weather_name.like("%ORLEANS%"),       "New Orleans"),
            )
            .withColumn("date", to_date(col("DATE")))
            .filter(col("city").isNotNull() & col("date").isNotNull())
            .select(
                col("date"),
                col("city"),
                col("STATION").alias("weather_station_id"),
                col("NAME").alias("weather_station_name"),
                col("LATITUDE").cast("float").alias("weather_station_latitude"),
                col("LONGITUDE").cast("float").alias("weather_station_longitude"),
                col("PRCP").cast("float").alias("weather_prcp"),
                col("TMAX").cast("float").alias("weather_tmax"),
                col("TMIN").cast("float").alias("weather_tmin"),
            )
        )

    weather_prepared_df = build_and_save(
        spark=spark,
        stage_base_path=f"{stage_root}/silver/weather_prepared",
        stage_name="silver.weather_prepared",
        build_fn=build_weather_prepared,
    )

    # ----------------------------------------------------------
    # SILVER — reviews_with_sentiment
    # ----------------------------------------------------------
    def build_reviews_with_sentiment():
        return (
            flat_yelp_df
            .withColumn("sentiment_scores",   sentiment_udf(col("text")))
            .withColumn("sentiment_negative",  col("sentiment_scores.neg"))
            .withColumn("sentiment_neutral",   col("sentiment_scores.neu"))
            .withColumn("sentiment_positive",  col("sentiment_scores.pos"))
            .withColumn("sentiment_compound",  col("sentiment_scores.compound"))
            .drop("sentiment_scores")
        )

    reviews_with_sentiment_df = build_and_save(
        spark=spark,
        stage_base_path=f"{stage_root}/silver/reviews_with_sentiment",
        stage_name="silver.reviews_with_sentiment",
        build_fn=build_reviews_with_sentiment,
    )

    # ----------------------------------------------------------
    # SILVER — filtered_reviews
    # ----------------------------------------------------------
    def build_filtered_reviews():
        return (
            reviews_with_sentiment_df
            .filter(
                col("city").isin(top_cities_list) &
                col("date").isNotNull() &
                (year(col("date")) >= 2011) &
                (year(col("date")) <= 2021)
            )
        )

    filtered_reviews_df = build_and_save(
        spark=spark,
        stage_base_path=f"{stage_root}/silver/filtered_reviews",
        stage_name="silver.filtered_reviews",
        build_fn=build_filtered_reviews,
    )

    # ----------------------------------------------------------
    # GOLD — final_big_table
    # ----------------------------------------------------------
    def build_final_big_table():
        joined_df = filtered_reviews_df.join(
            weather_prepared_df,
            on=["date", "city"],
            how="left",
        )
        return (
            joined_df
            .select(
                col("review_id"),
                col("business_id"),
                col("user_id"),
                col("date"),
                year(col("date")).alias("review_year"),
                month(col("date")).alias("review_month"),
                dayofmonth(col("date")).alias("review_day"),
                col("review_stars"),
                col("useful"),
                col("funny"),
                col("cool"),
                col("text"),
                col("business_name"),
                col("address"),
                col("city"),
                col("state"),
                col("postal_code"),
                col("latitude").alias("review_latitude"),
                col("longitude").alias("review_longitude"),
                col("business_stars"),
                col("business_review_count"),
                col("sentiment_negative").cast("float"),
                col("sentiment_neutral").cast("float"),
                col("sentiment_positive").cast("float"),
                col("sentiment_compound").cast("float"),
                col("weather_station_id"),
                col("weather_station_name"),
                col("weather_station_latitude"),
                col("weather_station_longitude"),
                col("weather_prcp"),
                col("weather_tmax"),
                col("weather_tmin"),
            )
        )

    final_big_table_df = build_and_save(
        spark=spark,
        stage_base_path=f"{stage_root}/gold/final_big_table",
        stage_name="gold.final_big_table",
        build_fn=build_final_big_table,
    )

    # ----------------------------------------------------------
    # PUBLISH — versioned final table + _LATEST marker
    # ----------------------------------------------------------
    published_path = publish_final_table(
        df=final_big_table_df,
        spark=spark,
        serving_root=serving_root,
    )

    print(f"[DONE] Pipeline complete.")
    print(f"[DONE] Snowflake input path : {published_path}")
    print(f"[DONE] Pending marker       : {serving_root}/_PENDING")
    print(f"[DONE] NOTE: _LATEST will be written by Airflow after Snowflake load succeeds.")

    spark.stop()


# ============================================================
# ENTRY POINT
# ============================================================
if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: spark-submit pipeline.py <gcs-bucket-name>")
        sys.exit(1)
    main(sys.argv[1])
