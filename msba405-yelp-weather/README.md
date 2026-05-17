# MSBA 405 — Yelp + NOAA Weather Data Pipeline

> **One command to run everything:**
> ```bash
> bash run_pipeline.sh
> ```

---

## 📊 Live Tableau Dashboard

> **[Click here to view the dashboard on Tableau Public](https://public.tableau.com/app/profile/tirth.patel3716/viz/MSBA_405/Dashboard?publish=yes)**
> No setup required — explore the data interactively in your browser.

---

## Table of Contents

1. [Project Overview](#1-project-overview)
2. [Architecture & Technology Decisions](#2-architecture--technology-decisions)
3. [How the Pipeline Works](#3-how-the-pipeline-works)
4. [Fault Tolerance & Data Integrity](#4-fault-tolerance--data-integrity)
5. [Prerequisites](#5-prerequisites)
6. [Repository Structure](#6-repository-structure)
7. [Step 1 — Clone the Repository](#7-step-1--clone-the-repository)
8. [Step 2 — GCS Bucket Setup](#8-step-2--gcs-bucket-setup)
9. [Step 3 — Upload Raw Data to GCS](#9-step-3--upload-raw-data-to-gcs)
10. [Step 4 — Install Local Dependencies](#10-step-4--install-local-dependencies)
11. [Step 5 — Configure the Pipeline](#11-step-5--configure-the-pipeline)
12. [Step 6 — Snowflake One-Time Setup](#12-step-6--snowflake-one-time-setup)
13. [Step 7 — Start Airflow](#13-step-7--start-airflow)
14. [Step 8 — Run the Full Pipeline](#14-step-8--run-the-full-pipeline)
15. [Step 9 — Verify Snowflake](#15-step-9--verify-snowflake)
16. [Step 10 — Connect Tableau](#16-step-10--connect-tableau)
17. [Variables Reference](#17-variables-reference)
18. [All Commands — Quick Reference](#18-all-commands--quick-reference)

---

## 1. Project Overview

This project implements a fully automated, fault-tolerant data engineering pipeline that answers one central analytical question:

> **"Does weather affect Yelp restaurant ratings and review sentiment?"**

The pipeline joins two completely independent, large-scale datasets:

- **Yelp Open Dataset** — millions of restaurant reviews and business attributes across 9 US cities
- **NOAA Global Surface Summary of Day** — daily weather observations (temperature, precipitation) from weather stations across those same cities

These datasets are joined on city and date using Apache Spark, enriched with VADER sentiment analysis on every review text, and loaded into a Snowflake star schema that powers a Tableau dashboard for interactive exploration.

### What Makes This Pipeline Production-Grade

- **Fault-tolerant Spark:** Every stage writes to a temporary path first and only commits atomically. If any stage fails, partial data is deleted and all previously committed stages remain untouched.
- **Two-phase commit across GCS and Snowflake:** Spark writes a `_PENDING` marker. Airflow loads Snowflake from `_PENDING`. Only after Snowflake is fully loaded and passes data quality checks does Airflow write `_LATEST`. If Snowflake fails, both the Snowflake schema AND the GCS data folder are deleted together. GCS and Snowflake are always in sync.
- **Automated orchestration:** Apache Airflow runs the entire pipeline — Spark job submission, GCS marker reading, all Snowflake loads — with a single command.

---

## 2. Architecture & Technology Decisions

This section explains not just what each technology does, but **why** it was chosen and what alternatives were considered and rejected.

### 2.1 Why Google Cloud Storage (GCS) for Raw Data and Intermediate Storage

GCS is the backbone of the storage layer for two reasons. First, the raw Yelp and NOAA datasets are several gigabytes — too large to commit to Git and too large to store locally across team members. GCS gives the whole team a single source of truth for the raw data. Second, Spark needs a distributed filesystem to read from and write to at scale. GCS acts as a reliable, versioned data lake for all Bronze, Silver, and Gold stage outputs.

The versioned folder structure (`/versions/<timestamp>/`) means every pipeline run produces a new immutable snapshot. Old versions are never overwritten — they accumulate until manually cleaned up. This gives you a full audit trail and makes rollbacks trivial.

### 2.2 Why Apache Spark for Data Processing (and Why We Run It Locally Instead of GCP Dataproc)

Spark handles the full Yelp dataset (multi-gigabyte JSON files) in memory-efficient distributed fashion and integrates naturally with GCS via the Hadoop GCS connector. The VADER sentiment UDF runs across all review texts in parallel across Spark workers.

**We initially built the pipeline on GCP Dataproc (managed Spark clusters) but abandoned it for several reasons.**

The biggest blocker was NLTK. The pipeline requires the VADER lexicon for sentiment analysis. Dataproc clusters have no internet access in a private subnet, so `pip install` packages at runtime is blocked — it calls PyPI which is unreachable. The standard workaround is Dataproc initialization actions: bash scripts that run on every cluster node at startup to pre-install dependencies from GCS. We implemented a custom `install_nltk_from_gcs.sh` init script that downloaded a pre-packaged NLTK wheel and the VADER lexicon data from GCS.

The problem was that Dataproc initialization actions were **extremely inconsistent**. The init script would succeed on some cluster creation attempts and silently fail on others, leaving NLTK missing on worker nodes. Since Spark workers load the UDF independently, a missing VADER lexicon on even one worker would crash that partition of the sentiment stage with a `LookupError`. Debugging required SSHing into individual cluster nodes to compare logs — all to discover a race condition between the init script and the node startup sequence. The 20-minute init timeout was frequently hit.

Beyond NLTK, Dataproc cluster creation took 8-12 minutes per run, added billing complexity, and required managing subnet configurations and GCP roles just to get clusters to boot correctly.

**Running Spark locally with `spark-submit --master local[*]` solves all of these problems.** PySpark installs cleanly via `pip`, NLTK and VADER install in seconds, and there are no network restrictions. The GCS connector JAR lets local Spark read and write `gs://` paths exactly as it would on a cluster. The trade-off is that local Spark is slower than a multi-node cluster, but for our dataset the pipeline completes in 30-90 minutes on a modern laptop, which is entirely acceptable for this project.

### 2.3 Why Apache Airflow for Orchestration (and Why We Run It Locally Instead of GCP Cloud Composer)

Airflow was chosen as the orchestration layer because it provides a visual DAG interface, task-level logging, retry logic, dependency management between tasks, and the ability to pass data between tasks via XCom. It also has mature provider packages for both Snowflake and Google Cloud that handle connection management cleanly.

**We initially tried GCP Cloud Composer (managed Airflow) but abandoned it for the following reasons.**

Cloud Composer environments on the GCP free trial are severely resource-constrained. During setup we repeatedly hit CPU quota limits (the environment requires more vCPUs than the free trial quota allows), persistent SSD disk size limits that could not be increased without filing a quota increase request, and service account permission issues that required working through multiple layers of IAM configuration. The Composer environment takes 20-30 minutes to create and another 10-15 minutes to deploy DAG file changes — making the development feedback loop painfully slow. Every DAG update required nearly half an hour to validate.

Additionally, Cloud Composer's Python environment management is rigid. Installing `apache-airflow-providers-snowflake` alongside the specific Snowflake connector dependencies frequently caused version conflicts that the managed environment could not resolve without rebuilding the entire Composer environment from scratch.

**Running Airflow locally is dramatically simpler.** `airflow standalone` starts everything in one command, DAG changes take effect in under 30 seconds, package installation is a single `pip install`, and there are no quota limits or billing concerns. Since the pipeline is triggered manually rather than on a continuous schedule, there is no operational reason to need a cloud-hosted orchestrator.

### 2.4 Why Snowflake for the Serving Layer

Snowflake separates storage from compute, meaning the warehouse (compute) can auto-suspend after 60 seconds of inactivity — the free trial credits last much longer as a result. Its `COPY INTO` command reads Snappy-compressed Parquet directly from GCS via a storage integration, with no intermediate ETL tool needed. The external stage (`@gcs_stage`) means Snowflake queries GCS at load time rather than copying data to its own internal storage first. Snowflake's SQL dialect also natively supports `MD5()` for surrogate key generation, `DAYNAME()`, `MONTHNAME()`, and `WEEKOFYEAR()` functions, making the star schema DDL clean and readable.

### 2.5 Why a Star Schema in Snowflake

The raw Spark output is a fully denormalized flat table — every row contains all review, business, weather, and sentiment attributes. This is ideal for Spark processing (no joins needed) but inefficient for Tableau. A flat table with millions of rows causes Tableau to run expensive full-table scans for every filter or aggregation.

The star schema normalizes this into:
- **FACT_REVIEWS** — one row per review, storing measures (stars, sentiment, weather) and foreign keys
- **DIM_DATE** — one row per date with calendar attributes (year, month, quarter, weekend flag)
- **DIM_BUSINESS** — one row per restaurant with location attributes
- **DIM_WEATHER_STATION** — one row per NOAA station with coordinates

This allows Tableau to push filter conditions down to small dimension tables first (e.g., filter by city in DIM_BUSINESS), dramatically reducing rows scanned in FACT_REVIEWS. Drill-down hierarchies (Year → Quarter → Month → Day, State → City → Business) map cleanly to dimension table columns.

Note: The file `snowflake_fact_dim.sql` in the repository contains the star schema DDL as a reference. In practice, the Airflow DAG builds all four tables automatically — you do not need to run that file manually.

### 2.6 Why Tableau for Visualization

Tableau's native Snowflake connector uses optimized SQL pushdown — aggregations and filters happen in Snowflake's compute engine, not locally in Tableau. The result is a responsive dashboard even against millions of rows. Tableau's drag-and-drop interface supports all four dashboard requirements from the project spec: slicing and dicing, drill-down/drill-up hierarchies, pivoting, and interactive exploration.

---

## 3. How the Pipeline Works

```
Your Local Machine (WSL / Linux / Mac)
═══════════════════════════════════════════════════════════════════════
  [Airflow Standalone]
         │
         │ Task 1: submit_spark_job  (BashOperator, 3hr timeout)
         │   spark-submit --master local[*] --driver-memory 4g
         │   ├── Reads raw files ←────────── gs://msba405-final-project/raw_data/
         │   ├── BRONZE: joins Yelp reviews + businesses (restaurants only)
         │   ├── SILVER: weather_cleaned  — merges two NOAA CSVs, removes duplicate station
         │   ├── SILVER: weather_prepared — maps station names to cities, parses dates
         │   ├── SILVER: reviews_with_sentiment — runs VADER UDF on every review text
         │   ├── SILVER: filtered_reviews — 9 target cities, years 2011–2021
         │   ├── GOLD:   final_big_table  — left-join reviews + weather on (date, city)
         │   ├── Writes versioned Parquet ──► gs://bucket/gold_data/versions/<ts>/
         │   ├── Writes _PENDING ───────────► gs://bucket/gold_data/_PENDING
         │   └── Does NOT write _LATEST
         │
         │ Task 2: read_pending_gcs_path  (PythonOperator)
         │   Reads _PENDING → pushes to XCom:
         │     latest_relative_path  (for COPY INTO @gcs_stage/<path>/)
         │     versioned_gcs_path    (full gs:// path, used by rollback)
         │
         │ Task 3: truncate_staging  (SQLExecuteQueryOperator → Snowflake)
         │ Task 4: load_staging_from_gcs  (SQLExecuteQueryOperator → Snowflake)
         │   COPY INTO STG_YELP_WEATHER
         │   PATTERN = '.*\.snappy\.parquet'  ← skips 0-byte _SUCCESS file Spark writes
         │   ON_ERROR = 'ABORT_STATEMENT'
         │
         │ Tasks 5a/5b/5c (parallel, SQLExecuteQueryOperator):
         │   CREATE DIM_DATE, CREATE DIM_BUSINESS, CREATE DIM_WEATHER_STATION
         │
         │ Task 6: create_fact_reviews  (SQLExecuteQueryOperator)
         │
         │ Task 7: data_quality_checks  (PythonOperator via SnowflakeHook)
         │   - No orphan date keys in FACT_REVIEWS
         │   - No orphan business keys in FACT_REVIEWS
         │   - All sentiment_compound values in [-1, 1]
         │   - FACT_REVIEWS has > 0 rows
         │
         │ Task 8: promote_to_latest  (PythonOperator via GCSHook)  ◄── COMMIT POINT
         │   Uploads _LATEST = versioned GCS path
         │   Deletes _PENDING and _PENDING_METADATA
         │   GCS and Snowflake are now confirmed in sync
         │
         └── pipeline_end  (EmptyOperator, trigger_rule=ALL_SUCCESS)

  On ANY failure from truncate_staging onward:
  full_rollback  (PythonOperator, trigger_rule=ONE_FAILED)
    ├── SnowflakeHook: DROP FACT_REVIEWS, DIM_DATE, DIM_BUSINESS, DIM_WEATHER_STATION
    ├── SnowflakeHook: TRUNCATE STG_YELP_WEATHER
    ├── GCSHook: delete all objects under gs://bucket/gold_data/versions/<this_run>/
    └── GCSHook: delete _PENDING  (_LATEST untouched → previous good version still live)
```

### Spark Configuration

| Setting | Value | Reason |
|---|---|---|
| `--master` | `local[*]` | Uses all available CPU cores on local machine |
| `--driver-memory` | `4g` | Driver holds shuffle data for large joins |
| `spark.driver.maxResultSize` | `2g` | Prevents OOM when collecting DataFrames |
| `spark.sql.shuffle.partitions` | `8` | Limits shuffle files on a single machine |
| `--jars` | GCS connector JAR | Teaches Spark how to read/write `gs://` paths |

---

## 4. Fault Tolerance & Data Integrity

### 4.1 Spark-Level Fault Tolerance

Every stage in `pipeline.py` uses the same atomic write pattern:

1. Write DataFrame to `gs://bucket/stage/_temp_<timestamp>/`
2. If write succeeds → atomically rename `_temp` → `final/<timestamp>/`
3. If write fails → delete `_temp`, raise exception

A failed run leaves no partial data behind. All previously committed stages remain untouched. The final publish step writes `_PENDING` instead of `_LATEST` — Spark alone cannot guarantee Snowflake will accept the data.

### 4.2 The Problem with the Old Approach

The original design had Spark write `_LATEST` immediately and Snowflake roll back only its own schema on failure. This created a gap: `_LATEST` could point at GCS data that was never successfully loaded into Snowflake, leaving the two systems permanently out of sync.

### 4.3 Two-Phase Commit (Current Approach)

```
Spark writes data → _PENDING written → Snowflake loads → promote_to_latest
                         │                   │ (if fails)        │
                    _LATEST untouched    full_rollback      Writes _LATEST
                                         drops Snowflake    deletes _PENDING
                                         deletes GCS folder
```

**The invariant:** `_LATEST` always and only points to a GCS folder whose data is confirmed in Snowflake. GCS and Snowflake are always in sync.

### 4.4 Failure Scenario Reference

| Failure Point | Rollback Action | Final State |
|---|---|---|
| Spark fails mid-stage | Spark deletes its own `_temp`. `_PENDING` never written. All downstream Airflow tasks skipped. | GCS clean. Snowflake untouched. `_LATEST` points at previous good version. |
| Snowflake load fails | `full_rollback` drops tables, deletes GCS versioned folder, deletes `_PENDING`. | GCS clean. Snowflake clean. `_LATEST` untouched. |
| Data quality checks fail | Same as Snowflake failure. | Same as above. |
| `promote_to_latest` fails | `full_rollback` fires. | Snowflake tables dropped. GCS folder deleted. Start over. |

---

## 5. Prerequisites

### Accounts Required

| Account | Notes |
|---|---|
| **Google Cloud Platform** | A GCP project. Use your $50 student coupon. **Do NOT enter a credit card** — GCP will freeze (not charge) at $0. AWS requires a card and will charge; GCP does not. |
| **Snowflake** | Free 30-day trial at [snowflake.com/try-snowflake](https://signup.snowflake.com). Select **GCP** as cloud provider, **US Central (Iowa)** as region — same region as GCS to avoid data transfer costs. |
| **GitHub** | For cloning the repository. |

### Local Software

| Software | Required Version | Check | Install (Ubuntu/WSL) |
|---|---|---|---|
| Python | 3.13 | `python3 --version` | Usually pre-installed on WSL Ubuntu 24 |
| Java JDK | 17 | `java -version` | `sudo apt-get install -y openjdk-17-jdk` |
| gcloud CLI | any | `gcloud version` | [cloud.google.com/sdk](https://cloud.google.com/sdk/docs/install) |
| Git | any | `git --version` | `sudo apt-get install -y git` |
| curl | any | `curl --version` | `sudo apt-get install -y curl` |

> **Java is the most important prerequisite.** PySpark is a JVM application with a Python wrapper — if `java -version` fails, Spark will not start and nothing else will work. Install Java 17 first, then open a new terminal before continuing.

> **WSL path note:** Windows files are accessible in WSL at `/mnt/c/Users/YourWindowsUsername/`. A key file in your Downloads folder is at `/mnt/c/Users/YourWindowsUsername/Downloads/keyfile.json`.

### GCP APIs to Enable

GCP Console → **APIs & Services → Enable APIs**: Cloud Storage API and IAM API. No Dataproc API needed — Spark runs locally.

---

## 6. Repository Structure

```
msba405-yelp-weather/
├── pipeline.py                  ← PySpark pipeline (writes _PENDING, not _LATEST)
├── airflow_snowflake_dag.py     ← Airflow DAG (two-phase commit + full rollback)
├── snowflake_staging.sql        ← Snowflake DDL reference (Steps 0–4)
├── snowflake_fact_dim.sql       ← Star schema DDL reference (handled by DAG automatically)
├── setup_airflow.sh             ← One-time local dependency installer
├── run_pipeline.sh              ← Single-command pipeline trigger
└── README.md                    ← This file
```

---

## 7. Step 1 — Clone the Repository

```bash
git clone https://github.com/<your-org>/msba405-yelp-weather.git
cd msba405-yelp-weather
```

---

## 8. Step 2 — GCS Bucket Setup

There are **two options** for this step. Choose whichever applies to you.

---

### Option A — Access the Team's Existing GCS Bucket (Recommended for Grading)

The raw data, Spark pipeline outputs, and all GCS artifacts are already present in our team's bucket. You do not need to create your own bucket or upload any data.

**Team bucket details:**

| Field | Value |
|---|---|
| **Bucket name** | `msba405-final-project` |
| **GCP Project** | `msba405-yelp-weather` |
| **Region** | `us-central1` |
| **Raw data path** | `gs://msba405-final-project/raw_data/` |
| **Gold data path** | `gs://msba405-final-project/gold_data/` |

**To get access:**

We have already granted **Storage Object Viewer** access to the GitHub email address you use for this course. You can authenticate directly with that email — no need to contact the team.

Once authenticated, verify access:

```bash
gcloud auth login
gcloud config set project msba405-yelp-weather

# Verify the raw data is accessible
gsutil ls gs://msba405-final-project/raw_data/

# Verify the gold data and _LATEST pointer exist
gsutil cat gs://msba405-final-project/gold_data/final_big_table/_LATEST
```

If both commands return output, your access is working. **Skip Step 3 entirely** — the data is already uploaded.

When configuring the pipeline in Step 5, use these values:

```python
GCS_BUCKET  = "msba405-final-project"
GCP_PROJECT = "msba405-yelp-weather"
```

> **Note on running the full pipeline with Option A:** With viewer access you cannot run the Spark job (it needs write access to create pipeline stage outputs). To run the full pipeline end-to-end including Spark, use Option B and create your own bucket. The Snowflake setup and Tableau visualization work with either option — Snowflake reads from our gold data directly.

---

### Option B — Create Your Own GCS Bucket

Use this option if you want to run the full pipeline end-to-end from scratch.

**8.1 Authenticate with GCP**

```bash
gcloud auth login
gcloud config set project YOUR_GCP_PROJECT_ID
```

Find your project ID in GCP Console → project dropdown → ID column (e.g., `msba405-yelp-weather`). This is the ID, not the display name — they can be different.

**8.2 Create the Bucket**

```bash
gsutil mb -p YOUR_GCP_PROJECT_ID -l us-central1 gs://your-bucket-name/
```

Use a globally unique name (e.g., `msba405-yelp-weather-yourname`). Region `us-central1` matches Snowflake's GCP US Central region — keeping them co-located avoids data transfer costs.

**8.3 Create a GCP Service Account and Key**

In **GCP Console → IAM & Admin → Service Accounts**:

1. Click **Create Service Account** → name it `airflow-pipeline-sa`
2. Assign role: **Storage Object Admin**
3. Click **Done**
4. Click the service account → **Keys tab → Add Key → Create new key → JSON**
5. Save the downloaded `.json` file — note its full path

> **Never commit this file to GitHub.** Add it to `.gitignore`. It grants write access to your GCS bucket.

---

## 9. Step 3 — Upload Raw Data to GCS

> **Skip this step if you are using Option A (team bucket) from Step 2.** The data is already there.

The four raw data files can be downloaded from our shared Google Drive folder:

> **📁 Google Drive Link:** https://drive.google.com/drive/folders/1-iIYqY0YH1XVgehlI1OtaMSAJtYeZ9E2?usp=sharing

The folder contains:
- `yelp_academic_dataset_review.json` — full Yelp review dataset
- `yelp_academic_dataset_business.json` — Yelp business attributes
- `4245303.csv` — NOAA weather data for the main eight cities
- `indianapolis_data.csv` — NOAA weather data for Indianapolis

After downloading, upload them to your GCS bucket:

```bash
gsutil -m cp yelp_academic_dataset_review.json    gs://your-bucket-name/raw_data/
gsutil -m cp yelp_academic_dataset_business.json  gs://your-bucket-name/raw_data/
gsutil -m cp 4245303.csv                          gs://your-bucket-name/raw_data/
gsutil -m cp indianapolis_data.csv                gs://your-bucket-name/raw_data/
```

Verify all four files are present:

```bash
gsutil ls gs://your-bucket-name/raw_data/
```

The `pipeline_stages/` and `gold_data/` directories are created automatically by the Spark job — do not create them manually.

---

## 10. Step 4 — Install Local Dependencies

Do this **once only**. Run from inside the cloned repository folder.

```bash
bash setup_airflow.sh
```

The script interactively prompts you for all required values — you do not need to export any variables beforehand. It automatically:

1. Checks Java is installed (prints the install command and exits clearly if not)
2. Checks Python, `python3-venv`, and `curl` are available
3. Auto-detects your Python version and builds the correct Airflow constraint URL
4. Creates a Python virtual environment at `~/airflow_venv`
5. Installs **Apache Airflow 3.1.3** with providers `snowflake>=6.0.0` and `google>=11.0.0`
   > Airflow 2.x has no support for Python 3.13. Version 3.1.3 is the minimum required.
6. Installs **PySpark 3.5.1** and adds `spark-submit` to your PATH in `~/.bashrc`
7. Installs **NLTK 3.9.1** and downloads the VADER lexicon, then verifies it works by running a test sentiment score
8. Downloads the **GCS connector JAR** to `~/airflow_deps/gcs-connector-hadoop3-latest.jar` — this JAR is what allows local Spark to read and write `gs://` paths by acting as a Hadoop filesystem plugin
9. Initialises the Airflow SQLite database with `airflow db migrate`
10. Creates an admin user and copies the DAG file to `~/airflow/dags/`
11. Creates the `snowflake_default` and `google_cloud_default` Airflow connections

**You will be prompted for these values:**

| Prompt | What to enter | Where to find it |
|---|---|---|
| Snowflake account identifier | `orgname-accountname` | Snowsight → click your name (bottom-left) → Account. If your URL is `app.snowflake.com/myorg/myaccount/` the value is `myorg-myaccount`. |
| Snowflake username | Your Snowflake login | The username you log in with |
| Snowflake password | Your Snowflake password | The password for that user |
| GCP key file path | Full absolute path to JSON key | e.g. `/mnt/c/Users/YourName/Downloads/key.json` |
| GCP project ID | Your GCP project ID | GCP Console → project dropdown → ID column |

---

## 11. Step 5 — Configure the Pipeline

Open `airflow_snowflake_dag.py` and update the **CONFIGURATION** block at the top — exactly **5 values**:

```python
GCS_BUCKET            = "your-bucket-name"
# e.g. "msba405-final-project" for team bucket, or your own bucket name

GCP_PROJECT           = "your-gcp-project-id"
# e.g. "msba405-yelp-weather" for team project, or your own project ID

PIPELINE_SCRIPT_PATH  = "/full/path/to/msba405-yelp-weather/pipeline.py"
# Find it by running: pwd   (from inside the cloned repo folder)
# WSL example: "/mnt/c/Users/YourName/Desktop/msba405-yelp-weather/pipeline.py"

GCS_CONNECTOR_JAR_PATH = os.path.expanduser(
    "~/airflow_deps/gcs-connector-hadoop3-latest.jar"
)
# This default is correct if you used setup_airflow.sh — do not change it

GCP_KEYFILE_PATH      = "/full/path/to/your/service-account-key.json"
# Must be a full absolute path — do NOT use ~ shorthand
# WSL example: "/mnt/c/Users/YourName/Downloads/msba405-key.json"
```

> The remaining constants (`SNOWFLAKE_CONN`, `SNOWFLAKE_DB`, `SNOWFLAKE_WH`, `RAW_SCHEMA`, `ANALYTICS_SCHEMA`) are correct as-is and do not need to change.

After editing, copy the updated file to the Airflow dags folder:

```bash
cp airflow_snowflake_dag.py ~/airflow/dags/
```

Verify the DAG loads with zero import errors:

```bash
source ~/airflow_venv/bin/activate
export AIRFLOW_HOME=~/airflow
airflow dags list-import-errors
# Must return: No data found
```

---

## 12. Step 6 — Snowflake One-Time Setup

Run all of this in **Snowsight** (Snowflake UI → click Worksheets in the left sidebar). Done **once** — every future pipeline run is fully automated.

> **SQL reference:** The file `snowflake_staging.sql` in the repository contains the DDL for this section. You can copy queries from there directly into Snowsight. **Two important notes:**
> - `snowflake_staging.sql` is missing the two `GRANT ALL ON SCHEMA` lines — these are required and are shown below. Without them SYSADMIN cannot create tables in the schemas.
> - Do **not** run the `COPY INTO` statement in that file — Airflow injects the correct versioned path at runtime.

### 12.1 Log into Snowsight

Go to [app.snowflake.com](https://app.snowflake.com) and log in.

### 12.2 Run the Full Setup Block as ACCOUNTADMIN

`CREATE STORAGE INTEGRATION` requires `ACCOUNTADMIN` — SYSADMIN does not have sufficient privileges for account-level objects. Additionally, `GRANT ALL ON DATABASE` does **not** cascade to schemas automatically — each schema needs its own explicit grant.

Run this entire block in one go:

```sql
USE ROLE ACCOUNTADMIN;

CREATE DATABASE  IF NOT EXISTS MSBA405_DB;
CREATE SCHEMA    IF NOT EXISTS MSBA405_DB.RAW;
CREATE SCHEMA    IF NOT EXISTS MSBA405_DB.ANALYTICS;

CREATE WAREHOUSE IF NOT EXISTS MSBA405_WH
    WAREHOUSE_SIZE      = 'X-SMALL'
    AUTO_SUSPEND        = 60
    AUTO_RESUME         = TRUE
    INITIALLY_SUSPENDED = TRUE;

-- Grant SYSADMIN access to warehouse, database, AND both schemas.
-- The two GRANT ON SCHEMA lines are critical — without them SYSADMIN
-- cannot create tables in RAW or ANALYTICS even with GRANT ON DATABASE.
GRANT USAGE ON WAREHOUSE  MSBA405_WH           TO ROLE SYSADMIN;
GRANT ALL   ON DATABASE   MSBA405_DB           TO ROLE SYSADMIN;
GRANT ALL   ON SCHEMA     MSBA405_DB.RAW       TO ROLE SYSADMIN;
GRANT ALL   ON SCHEMA     MSBA405_DB.ANALYTICS TO ROLE SYSADMIN;

-- Create GCS storage integration (requires ACCOUNTADMIN)
CREATE STORAGE INTEGRATION IF NOT EXISTS gcs_integration
    TYPE                      = EXTERNAL_STAGE
    STORAGE_PROVIDER          = 'GCS'
    ENABLED                   = TRUE
    STORAGE_ALLOWED_LOCATIONS = ('gcs://your-bucket-name/');

-- Allow SYSADMIN to use the integration
GRANT USAGE ON INTEGRATION gcs_integration TO ROLE SYSADMIN;
```

Replace `your-bucket-name` with your actual GCS bucket name.

> **AUTO_SUSPEND = 60** suspends the warehouse after 60 seconds of inactivity. Without this, the warehouse runs continuously and drains your free trial credits in days rather than weeks.

### 12.3 Get the Snowflake Service Account Email

Still as ACCOUNTADMIN:

```sql
DESC INTEGRATION gcs_integration;
```

Find the row where **property** = `STORAGE_GCP_SERVICE_ACCOUNT`. Copy the **property_value** — it looks like `xyz1234@gcp-sa-snowflake.iam.gserviceaccount.com`.

### 12.4 Grant GCS Access to Snowflake

In **GCP Console → Cloud Storage → your-bucket-name → Permissions**:

1. Click **Grant Access**
2. Paste the service account email as the principal
3. Role: **Storage Object Admin**
4. Click **Save**

Without this step Snowflake cannot read from GCS and all COPY INTO commands will fail with an access denied error.

### 12.5 Create Stage, File Format, and Staging Table as SYSADMIN

Snowflake does not remember context between sessions or role switches — always include the USE statements at the top.

First verify you are in the right context:

```sql
USE ROLE      SYSADMIN;
USE WAREHOUSE MSBA405_WH;
USE DATABASE  MSBA405_DB;
USE SCHEMA    RAW;

SELECT CURRENT_ROLE(), CURRENT_WAREHOUSE(), CURRENT_DATABASE(), CURRENT_SCHEMA();
-- Must return: SYSADMIN | MSBA405_WH | MSBA405_DB | RAW
```

Only proceed if all four values are correct:

```sql
USE ROLE      SYSADMIN;
USE WAREHOUSE MSBA405_WH;
USE DATABASE  MSBA405_DB;
USE SCHEMA    RAW;

CREATE OR REPLACE STAGE gcs_stage
    URL                 = 'gcs://your-bucket-name/'
    STORAGE_INTEGRATION = gcs_integration
    FILE_FORMAT         = (TYPE = PARQUET SNAPPY_COMPRESSION = TRUE);

CREATE OR REPLACE FILE FORMAT parquet_format
    TYPE               = PARQUET
    SNAPPY_COMPRESSION = TRUE;

CREATE OR REPLACE TABLE STG_YELP_WEATHER (
    review_id                 STRING,
    business_id               STRING,
    user_id                   STRING,
    date                      DATE,
    review_year               INTEGER,
    review_month              INTEGER,
    review_day                INTEGER,
    review_stars              FLOAT,
    useful                    INTEGER,
    funny                     INTEGER,
    cool                      INTEGER,
    text                      STRING,
    business_name             STRING,
    address                   STRING,
    city                      STRING,
    state                     STRING,
    postal_code               STRING,
    review_latitude           FLOAT,
    review_longitude          FLOAT,
    business_stars            FLOAT,
    business_review_count     INTEGER,
    sentiment_negative        FLOAT,
    sentiment_neutral         FLOAT,
    sentiment_positive        FLOAT,
    sentiment_compound        FLOAT,
    weather_station_id        STRING,
    weather_station_name      STRING,
    weather_station_latitude  FLOAT,
    weather_station_longitude FLOAT,
    weather_prcp              FLOAT,
    weather_tmax              FLOAT,
    weather_tmin              FLOAT,
    ingested_at               TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Verify all three objects were created
SHOW STAGES;
SHOW FILE FORMATS;
SELECT COUNT(*) FROM MSBA405_DB.RAW.STG_YELP_WEATHER;
-- Expected: 0 rows (empty is correct at this point)
```

---

## 13. Step 7 — Start Airflow

### Recommended: Standalone (One Terminal)

```bash
source ~/airflow_venv/bin/activate
export AIRFLOW_HOME=~/airflow
airflow standalone
```

This starts the API server, scheduler, triggerer, and DAG processor all at once. The login credentials are printed in the terminal when it starts:

```
standalone | Login with username: admin  password: <generated_password>
```

If you missed the password, retrieve it with:

```bash
cat ~/airflow/simple_auth_manager_passwords.json.generated
```

### Alternative: Two Separate Terminals

```bash
# Terminal 1 — API Server
source ~/airflow_venv/bin/activate && export AIRFLOW_HOME=~/airflow
airflow api-server --port 8080

# Terminal 2 — Scheduler
source ~/airflow_venv/bin/activate && export AIRFLOW_HOME=~/airflow
airflow scheduler
```

> **`airflow webserver` was removed in Airflow 3.x.** Use `airflow api-server` or `airflow standalone`.

### Open the UI and Verify

Go to **http://localhost:8080** and log in. Click **Dags** in the left sidebar — not the Home page (the Home page only shows stats). You will see `msba405_yelp_weather_snowflake` with a blue paused toggle. Verify it loaded with no errors:

```bash
source ~/airflow_venv/bin/activate && export AIRFLOW_HOME=~/airflow
airflow dags list | grep msba405
# Expected: msba405_yelp_weather_snowflake listed with is_paused=True
```

---

## 14. Step 8 — Run the Full Pipeline

With Airflow running, open a new terminal and run:

```bash
source ~/airflow_venv/bin/activate
export AIRFLOW_HOME=~/airflow
bash run_pipeline.sh
```

The script unpauses the DAG, triggers a new run, and polls every 20 seconds printing the current state. It has a 3-hour timeout.

### What Each Task Does

| Task | Operator | What happens | Duration |
|---|---|---|---|
| `pipeline_start` | EmptyOperator | Sentinel | Instant |
| `submit_spark_job` | BashOperator | Runs `spark-submit --master local[*]`. All Bronze/Silver/Gold transforms + VADER sentiment. Writes versioned Parquet and `_PENDING`. Does NOT write `_LATEST`. | 20–45 min |
| `read_pending_gcs_path` | PythonOperator | Reads `_PENDING` via GCSHook. Pushes `latest_relative_path` (for COPY INTO) and `versioned_gcs_path` (for rollback) to XCom. | Instant |
| `truncate_staging` | SQLExecuteQueryOperator | `TRUNCATE TABLE STG_YELP_WEATHER` — idempotent on re-runs | < 1 min |
| `load_staging_from_gcs` | SQLExecuteQueryOperator | `COPY INTO STG_YELP_WEATHER` from versioned GCS folder. `PATTERN = '.*\.snappy\.parquet'` skips the 0-byte `_SUCCESS` marker file Spark writes in every output folder. | 2–5 min |
| `create_dim_date/business/station` | SQLExecuteQueryOperator (×3) | Three dimension tables built in parallel | 1–2 min |
| `create_fact_reviews` | SQLExecuteQueryOperator | FACT_REVIEWS built after all three dims complete | 1–2 min |
| `data_quality_checks` | PythonOperator | Four checks via SnowflakeHook. Raises `ValueError` on failure which triggers rollback. | < 1 min |
| `promote_to_latest` | PythonOperator | **COMMIT POINT.** Uploads `_LATEST`. Deletes `_PENDING` and `_PENDING_METADATA`. GCS and Snowflake confirmed in sync. | Instant |
| `pipeline_end` | EmptyOperator | Only reached if ALL tasks succeed (`trigger_rule=ALL_SUCCESS`) | Instant |
| `full_rollback` | PythonOperator | **Automatic on any failure** (`trigger_rule=ONE_FAILED`). Drops all analytics tables, truncates staging, deletes GCS versioned folder object-by-object, deletes `_PENDING`. `_LATEST` is never touched. | 1–2 min |

### Monitor the Run

- **Airflow UI:** http://localhost:8080 → Dags → `msba405_yelp_weather_snowflake` → click the running run → click any task box → **Log**
- **GCS progress:** `gsutil ls gs://your-bucket-name/pipeline_stages/` to watch Spark stages fill up

---

## 15. Step 9 — Verify Snowflake

After the pipeline completes successfully, run these checks in Snowsight:

```sql
-- Row counts
SELECT 'FACT_REVIEWS'        AS tbl, COUNT(*) AS rows FROM MSBA405_DB.ANALYTICS.FACT_REVIEWS
UNION ALL SELECT 'DIM_DATE',            COUNT(*) FROM MSBA405_DB.ANALYTICS.DIM_DATE
UNION ALL SELECT 'DIM_BUSINESS',        COUNT(*) FROM MSBA405_DB.ANALYTICS.DIM_BUSINESS
UNION ALL SELECT 'DIM_WEATHER_STATION', COUNT(*) FROM MSBA405_DB.ANALYTICS.DIM_WEATHER_STATION;

-- Referential integrity (both must return 0)
SELECT COUNT(*) AS orphan_dates
FROM MSBA405_DB.ANALYTICS.FACT_REVIEWS f
LEFT JOIN MSBA405_DB.ANALYTICS.DIM_DATE d ON f.date_key = d.date_key
WHERE d.date_key IS NULL;

SELECT COUNT(*) AS orphan_businesses
FROM MSBA405_DB.ANALYTICS.FACT_REVIEWS f
LEFT JOIN MSBA405_DB.ANALYTICS.DIM_BUSINESS b ON f.business_sk = b.business_sk
WHERE b.business_sk IS NULL;

-- Sample star-schema query
SELECT
    d.year, d.month_name, b.city, b.state,
    ROUND(AVG(f.review_stars), 2)        AS avg_stars,
    ROUND(AVG(f.sentiment_compound), 3)  AS avg_sentiment,
    ROUND(AVG(f.weather_tmax / 10.0), 1) AS avg_max_temp_celsius,
    COUNT(*)                             AS review_count
FROM MSBA405_DB.ANALYTICS.FACT_REVIEWS f
JOIN MSBA405_DB.ANALYTICS.DIM_DATE     d  ON f.date_key    = d.date_key
JOIN MSBA405_DB.ANALYTICS.DIM_BUSINESS b  ON f.business_sk = b.business_sk
LEFT JOIN MSBA405_DB.ANALYTICS.DIM_WEATHER_STATION ws ON f.station_sk = ws.station_sk
GROUP BY 1, 2, 3, 4
ORDER BY d.year, d.month_name
LIMIT 20;
```

Verify the two-phase commit completed:

```bash
# _LATEST should exist and contain the versioned folder path
gsutil cat gs://your-bucket-name/gold_data/final_big_table/_LATEST

# _PENDING should be gone (deleted by promote_to_latest)
gsutil ls gs://your-bucket-name/gold_data/final_big_table/_PENDING
# Expected: No objects matched
```

> **Temperature units:** `weather_tmax` and `weather_tmin` are in **tenths of degrees Celsius** (NOAA native unit). Divide by 10 to get Celsius. A value of 250 means 25.0°C.

---

## 16. Step 10 — Connect Tableau

### 16.1 Live Dashboard (Tableau Public)

The team has published the dashboard to Tableau Public. You can explore the data interactively without any local setup:

> **📊 Tableau Public Dashboard:** https://public.tableau.com/app/profile/tirth.patel3716/viz/MSBA_405/Dashboard?publish=yes

---

### 16.2 Connect Your Own Tableau to Snowflake

If you want to build your own dashboards or explore the data in Tableau Desktop:

**Install the Snowflake ODBC Driver**

Download from [developers.snowflake.com/odbc](https://developers.snowflake.com/odbc/) and install for your OS. Restart Tableau after installing.

**Connect in Tableau**

1. Open Tableau Desktop or Tableau Public
2. Click **Connect → To a Server → Snowflake**
3. Enter connection details:

| Field | Value |
|---|---|
| Server | `orgname-accountname.snowflakecomputing.com` |
| Role | `SYSADMIN` |
| Warehouse | `MSBA405_WH` |
| Database | `MSBA405_DB` |
| Schema | `ANALYTICS` |
| Authentication | Username and Password |

4. After signing in, select `MSBA405_DB` and `ANALYTICS` from the dropdowns on the left

**Build the Data Model**

1. Drag `FACT_REVIEWS` onto the canvas
2. Drag `DIM_DATE` → join on `date_key = date_key` (Inner)
3. Drag `DIM_BUSINESS` → join on `business_sk = business_sk` (Inner)
4. Drag `DIM_WEATHER_STATION` → join on `station_sk = station_sk` (Left — some reviews have no weather match)
5. Click **Extract → Save** as a `.hyper` file — this copies data locally for fast offline queries and avoids burning Snowflake free trial credits on every dashboard click

**Create Calculated Fields for Temperature**

`weather_tmax` and `weather_tmin` are in tenths of °C. Before using them in any chart, create calculated fields:

- Right-click the data panel → **Create Calculated Field**
- Name: `Max Temp (°C)` → Formula: `[WEATHER_TMAX] / 10.0`
- Name: `Min Temp (°C)` → Formula: `[WEATHER_TMIN] / 10.0`

**Recommended Fields**

| Category | Fields |
|---|---|
| Slice & dice | `city`, `state`, `business_name`, `year`, `month_name`, `quarter`, `is_weekend` |
| Drill hierarchies | Year → Quarter → Month → Day / State → City → Business Name |
| Review measures | `review_stars`, `useful`, `funny`, `cool` |
| Sentiment measures | `sentiment_compound`, `sentiment_positive`, `sentiment_negative`, `sentiment_neutral` |
| Weather measures | `Max Temp (°C)` (calculated), `Min Temp (°C)` (calculated), `weather_prcp` |

---

## 17. Variables Reference

| Variable | What it is | Where to find it |
|---|---|---|
| `your-bucket-name` | GCS bucket name | Use `msba405-final-project` for team bucket, or GCP Console → Cloud Storage → Buckets for your own |
| `YOUR_GCP_PROJECT_ID` | GCP project ID | Use `msba405-yelp-weather` for team project, or GCP Console → project dropdown → ID column |
| `SNOWFLAKE_ACCOUNT` | Snowflake org-account identifier | Snowsight → your name (bottom-left) → Account. Format: `orgname-accountname` |
| `SNOWFLAKE_USER` | Snowflake login username | The username you log into Snowflake with |
| `SNOWFLAKE_PASSWORD` | Snowflake password | The password for your Snowflake user |
| `GCP_KEYFILE_PATH` | GCP service account JSON key path | Full absolute path to the `.json` file from Step 8.3 |
| `PIPELINE_SCRIPT_PATH` | Path to `pipeline.py` | Run `pwd` inside the cloned repo, append `/pipeline.py` |
| `GCS_CONNECTOR_JAR_PATH` | GCS connector JAR path | `~/airflow_deps/gcs-connector-hadoop3-latest.jar` (set by setup script) |

---

## 18. All Commands — Quick Reference

```bash
# ── ONCE: Authenticate with GCP ──────────────────────────────────────────────
gcloud auth login
gcloud config set project YOUR_GCP_PROJECT_ID

# ── ONCE: Create bucket (Option B only) ──────────────────────────────────────
gsutil mb -p YOUR_GCP_PROJECT_ID -l us-central1 gs://your-bucket-name/

# ── ONCE: Upload raw data (Option B only) ────────────────────────────────────
# Download files from:
# https://drive.google.com/drive/folders/1-iIYqY0YH1XVgehlI1OtaMSAJtYeZ9E2?usp=sharing
gsutil -m cp yelp_academic_dataset_review.json    gs://your-bucket-name/raw_data/
gsutil -m cp yelp_academic_dataset_business.json  gs://your-bucket-name/raw_data/
gsutil -m cp 4245303.csv                          gs://your-bucket-name/raw_data/
gsutil -m cp indianapolis_data.csv                gs://your-bucket-name/raw_data/

# ── ONCE: Snowflake DDL ───────────────────────────────────────────────────────
# Run SQL from Section 12 in Snowsight
# Reference queries are in snowflake_staging.sql
# NOTE: snowflake_staging.sql is missing the two GRANT ALL ON SCHEMA lines —
#       always use the grants shown in Section 12.2 of this README

# ── ONCE: Install local dependencies ─────────────────────────────────────────
bash setup_airflow.sh
# (prompts interactively for Snowflake credentials, GCP key path, GCP project)

# ── ONCE: Update 5 config values in airflow_snowflake_dag.py then deploy ─────
# (edit GCS_BUCKET, GCP_PROJECT, PIPELINE_SCRIPT_PATH,
#  GCS_CONNECTOR_JAR_PATH, GCP_KEYFILE_PATH)
cp airflow_snowflake_dag.py ~/airflow/dags/
source ~/airflow_venv/bin/activate && export AIRFLOW_HOME=~/airflow
airflow dags list-import-errors   # must return: No data found

# ── EVERY SESSION: Start Airflow ─────────────────────────────────────────────
source ~/airflow_venv/bin/activate
export AIRFLOW_HOME=~/airflow
airflow standalone
# UI: http://localhost:8080
# Retrieve login password:
cat ~/airflow/simple_auth_manager_passwords.json.generated

# ── RUN THE PIPELINE (second terminal) ───────────────────────────────────────
source ~/airflow_venv/bin/activate
export AIRFLOW_HOME=~/airflow
bash run_pipeline.sh

# ── VERIFY AFTER SUCCESS ──────────────────────────────────────────────────────
# _LATEST should exist and contain the versioned path
gsutil cat gs://your-bucket-name/gold_data/final_big_table/_LATEST

# _PENDING should be gone (deleted by promote_to_latest)
gsutil ls gs://your-bucket-name/gold_data/final_big_table/_PENDING
# Expected: No objects matched
```
