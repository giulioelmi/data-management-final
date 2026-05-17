#!/usr/bin/env bash
# =============================================================
# setup_airflow.sh
# MSBA 405 — One-time local setup: Airflow + PySpark + NLTK
#
# Usage:
#   bash setup_airflow.sh
#
# The script will PROMPT you for all required values.
# You do NOT need to export any variables beforehand.
# =============================================================

# ── Trap: print the exact line number of any failure ─────────
set -euo pipefail
trap 'echo ""; echo "==> SCRIPT FAILED at line $LINENO"; echo "==> Last command: $BASH_COMMAND"; echo "==> Fix the issue above and re-run: bash setup_airflow.sh"' ERR

# ── Versions ──────────────────────────────────────────────────
AIRFLOW_VERSION="3.1.3"
PYSPARK_VERSION="3.5.1"
NLTK_VERSION="3.9.1"

# ── Paths ─────────────────────────────────────────────────────
VENV_DIR="${HOME}/airflow_venv"
AIRFLOW_HOME="${HOME}/airflow"
DEPS_DIR="${HOME}/airflow_deps"
GCS_JAR_URL="https://storage.googleapis.com/hadoop-lib/gcs/gcs-connector-hadoop3-latest.jar"

export AIRFLOW_HOME

# ── Plain output helpers (no color codes — safe on all WSL terminals) ─────────
banner() {
    echo ""
    echo "========================================================"
    echo "  $1"
    echo "========================================================"
    echo ""
}

step()  { echo ""; echo "--- [$1] $2 ---"; }
ok()    { echo "    OK: $1"; }
info()  { echo "    --> $1"; }
fail()  {
    echo ""
    echo "!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!"
    echo "  ERROR: $1"
    echo "!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!"
    echo ""
    exit 1
}

# ── Prompt helper: prompt_var VAR_NAME "Display name" "hint" ──
# Sets the variable in the current shell.
# If the variable is already exported, shows the current value and asks to keep it.
prompt_var() {
    local var_name="$1"
    local display_name="$2"
    local hint="$3"
    local current_val="${!var_name:-}"

    if [ -n "$current_val" ]; then
        echo "    $display_name is already set to: $current_val"
        read -rp "    Keep this value? [Y/n]: " keep
        keep="${keep:-Y}"
        if [[ "$keep" =~ ^[Yy]$ ]]; then
            return 0
        fi
    fi

    echo ""
    echo "    $display_name"
    echo "    ($hint)"
    while true; do
        if [[ "$var_name" == *"PASSWORD"* ]]; then
            read -rsp "    Enter value (hidden): " value
            echo ""
        else
            read -rp "    Enter value: " value
        fi
        if [ -n "$value" ]; then
            eval "export ${var_name}=\"\$value\""
            break
        else
            echo "    Value cannot be empty. Please try again."
        fi
    done
}

# ═══════════════════════════════════════════════════════════════
banner "MSBA 405 — Local Pipeline Setup"
# ═══════════════════════════════════════════════════════════════

echo "This script will set up everything needed to run the pipeline."
echo "You will be prompted for your Snowflake and GCP credentials."
echo ""
echo "Have the following ready before continuing:"
echo "  1. Your Snowflake account identifier  (e.g. myorg-myaccount)"
echo "  2. Your Snowflake username and password"
echo "  3. The full path to your GCP service account JSON key file"
echo "  4. Your GCP project ID"
echo ""
read -rp "Press ENTER to begin, or Ctrl+C to cancel..."

# ═══════════════════════════════════════════════════════════════
echo ""
echo "========================================================"
echo "  STEP 0/9 — Collect credentials"
echo "========================================================"
echo ""
echo "Where to find each value:"
echo "  Snowflake account : Log into Snowsight → click your name"
echo "                      (bottom-left) → Account."
echo "                      Format is: orgname-accountname"
echo "  Snowflake user    : The login username for your Snowflake account"
echo "  Snowflake password: The password for that user"
echo "  GCP key file      : Full path to the .json key file you downloaded"
echo "                      from GCP Console → IAM → Service Accounts → Keys"
echo "                      Example: /home/tirth/msba405-key.json"
echo "                      On WSL it might be under /mnt/c/Users/tirth/..."
echo "  GCP project ID    : GCP Console → click project dropdown → ID column"
echo "                      Example: msba405-yelp-weather"
echo ""

prompt_var "SNOWFLAKE_ACCOUNT"  "Snowflake account identifier" "e.g. myorg-myaccount (NOT the full URL)"
prompt_var "SNOWFLAKE_USER"     "Snowflake username"           "e.g. MSBA405_USER or your login email"
prompt_var "SNOWFLAKE_PASSWORD" "Snowflake password"           "your Snowflake password"
prompt_var "GCP_KEYFILE_PATH"   "GCP service account JSON key file path" "full absolute path, e.g. /home/tirth/msba405-key.json"
prompt_var "GCP_PROJECT"        "GCP project ID"               "e.g. msba405-yelp-weather"

# Validate key file exists
if [ ! -f "$GCP_KEYFILE_PATH" ]; then
    echo ""
    echo "The file '$GCP_KEYFILE_PATH' does not exist."
    echo ""
    echo "If your key file is in your Windows Downloads folder, the WSL path is:"
    echo "  /mnt/c/Users/YourWindowsUsername/Downloads/your-key-file.json"
    echo ""
    fail "GCP key file not found. Check the path and re-run."
fi
ok "GCP key file found at: $GCP_KEYFILE_PATH"

# ═══════════════════════════════════════════════════════════════
step "0/9" "Checking prerequisites"
# ═══════════════════════════════════════════════════════════════

# ── Check Python ──────────────────────────────────────────────
if ! command -v python3 &>/dev/null; then
    fail "python3 not found. Install it with: sudo apt-get install -y python3 python3-pip python3-venv"
fi

PYTHON_FULL_VERSION=$(python3 -c "import sys; print(f'{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}')")
PYTHON_MAJOR=$(python3 -c "import sys; print(sys.version_info.major)")
PYTHON_MINOR=$(python3 -c "import sys; print(sys.version_info.minor)")
ok "Python found: $PYTHON_FULL_VERSION"

# Airflow 2.9.3 supports Python 3.8 - 3.12
if [ "$PYTHON_MAJOR" -lt 3 ] || [ "$PYTHON_MINOR" -lt 8 ]; then
    fail "Python 3.8+ is required. Found: $PYTHON_FULL_VERSION. Upgrade Python and re-run."
fi

# Build the constraint URL using the ACTUAL installed Python version
CONSTRAINT_PYTHON="${PYTHON_MAJOR}.${PYTHON_MINOR}"
CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${CONSTRAINT_PYTHON}.txt"
info "Using Airflow constraint URL for Python ${CONSTRAINT_PYTHON}: $CONSTRAINT_URL"

# ── Check Java ────────────────────────────────────────────────
if ! command -v java &>/dev/null; then
    echo ""
    echo "Java is NOT installed. Java is required by PySpark."
    echo "Install it now with:"
    echo "  sudo apt-get update && sudo apt-get install -y openjdk-17-jdk"
    echo "Then close this terminal, open a new one, and re-run: bash setup_airflow.sh"
    echo ""
    fail "Java not found. Install Java 17 and re-run."
fi
JAVA_VERSION=$(java -version 2>&1 | head -1)
ok "Java found: $JAVA_VERSION"

# ── Check python3-venv ────────────────────────────────────────
if ! python3 -m venv --help &>/dev/null; then
    echo ""
    echo "python3-venv module is missing. Install it with:"
    echo "  sudo apt-get install -y python3-venv python3-pip"
    echo ""
    fail "python3-venv not found."
fi
ok "python3-venv available"

# ── Check curl ────────────────────────────────────────────────
if ! command -v curl &>/dev/null; then
    fail "curl not found. Install it with: sudo apt-get install -y curl"
fi
ok "curl available"

# ═══════════════════════════════════════════════════════════════
step "1/9" "Creating Python virtual environment at ${VENV_DIR}"
# ═══════════════════════════════════════════════════════════════
if [ ! -d "$VENV_DIR" ]; then
    python3 -m venv "${VENV_DIR}"
    ok "Virtual environment created"
else
    ok "Virtual environment already exists — reusing it"
fi

# Activate the venv — everything from here runs inside it
# shellcheck disable=SC1091
source "${VENV_DIR}/bin/activate"
ok "Virtual environment activated"

# ═══════════════════════════════════════════════════════════════
step "2/9" "Installing Apache Airflow ${AIRFLOW_VERSION}"
# ═══════════════════════════════════════════════════════════════
echo "    This may take 3-5 minutes..."
pip install --upgrade pip setuptools wheel --quiet

# Install Airflow + providers in ONE pip call without --constraint.
#
# Why no constraint file?
#   The constraint file pins apache-airflow-providers-common-compat and
#   apache-airflow-providers-common-sql at exact versions (==) that are
#   older than what providers-snowflake>=6.11 and providers-google>=20.0
#   require. Because constraint pins are exact (==), they cannot be
#   overridden by a separate pip install call — pip merges the specs and
#   raises a conflict. The only reliable fix is to resolve everything
#   in a single pip pass without the constraint, letting pip find a
#   mutually compatible set of versions for all packages at once.
pip install \
    "apache-airflow==${AIRFLOW_VERSION}" \
    "apache-airflow-providers-snowflake>=6.0.0" \
    "apache-airflow-providers-google>=11.0.0" \
    --quiet
ok "Airflow ${AIRFLOW_VERSION} installed"

# ═══════════════════════════════════════════════════════════════
step "3/9" "Installing PySpark ${PYSPARK_VERSION}"
# ═══════════════════════════════════════════════════════════════
pip install "pyspark==${PYSPARK_VERSION}" --quiet
ok "PySpark installed"

# Verify spark-submit is on PATH
SPARK_SUBMIT_PATH=$(python -c "import pyspark, os; print(os.path.join(os.path.dirname(pyspark.__file__), 'bin', 'spark-submit'))")
if [ ! -f "$SPARK_SUBMIT_PATH" ]; then
    fail "spark-submit not found at expected path: $SPARK_SUBMIT_PATH"
fi

SPARK_BIN_DIR=$(dirname "$SPARK_SUBMIT_PATH")
export PATH="${SPARK_BIN_DIR}:${PATH}"
ok "spark-submit found at: $SPARK_SUBMIT_PATH"

# Persist spark-submit on PATH for future shell sessions
SHELL_RC="${HOME}/.bashrc"
# WSL always uses bash, so .bashrc is always correct here
if ! grep -q "msba405_spark_path" "$SHELL_RC" 2>/dev/null; then
    {
        echo ""
        echo "# msba405_spark_path — added by setup_airflow.sh"
        echo "export PATH=\"${SPARK_BIN_DIR}:\${PATH}\""
    } >> "$SHELL_RC"
    ok "Added spark-submit to PATH in ~/.bashrc (takes effect in new terminals)"
fi

# ═══════════════════════════════════════════════════════════════
step "4/9" "Installing NLTK ${NLTK_VERSION} and VADER lexicon"
# ═══════════════════════════════════════════════════════════════
pip install "nltk==${NLTK_VERSION}" --quiet
python3 - <<'PYEOF'
import nltk
import os
import sys

print("    Downloading VADER lexicon...")
try:
    nltk.download('vader_lexicon', quiet=True)
    # Verify it actually loaded
    from nltk.sentiment import SentimentIntensityAnalyzer
    sia = SentimentIntensityAnalyzer()
    test = sia.polarity_scores("This is great!")
    print(f"    VADER verified — test score: {test}")
except Exception as e:
    print(f"    ERROR downloading VADER: {e}", file=sys.stderr)
    sys.exit(1)
PYEOF
ok "NLTK and VADER lexicon installed and verified"

# ═══════════════════════════════════════════════════════════════
step "5/9" "Downloading GCS connector JAR"
# ═══════════════════════════════════════════════════════════════
mkdir -p "${DEPS_DIR}"
GCS_JAR_PATH="${DEPS_DIR}/gcs-connector-hadoop3-latest.jar"

if [ -f "$GCS_JAR_PATH" ]; then
    ok "GCS connector JAR already exists — skipping download"
else
    info "Downloading from Google Cloud Storage (this is ~10 MB)..."
    if curl -fsSL -o "${GCS_JAR_PATH}" "${GCS_JAR_URL}"; then
        ok "GCS connector JAR saved to: ${GCS_JAR_PATH}"
    else
        fail "Failed to download GCS connector JAR. Check your internet connection and re-run."
    fi
fi

# ═══════════════════════════════════════════════════════════════
step "6/9" "Initialising Airflow database"
# ═══════════════════════════════════════════════════════════════
mkdir -p "${AIRFLOW_HOME}/dags"
# Airflow 3.x only supports 'db migrate' — 'db init' was removed
airflow db migrate
ok "Airflow database initialised"

# ═══════════════════════════════════════════════════════════════
step "7/9" "Creating Airflow admin user"
# ═══════════════════════════════════════════════════════════════
airflow users create \
    --username admin \
    --password admin \
    --firstname MSBA \
    --lastname 405 \
    --role Admin \
    --email admin@msba405.edu 2>/dev/null \
    && ok "Admin user created (username: admin, password: admin)" \
    || ok "Admin user already exists — skipping"

# ═══════════════════════════════════════════════════════════════
step "8/9" "Copying DAG file to Airflow dags folder"
# ═══════════════════════════════════════════════════════════════
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DAG_SRC="${SCRIPT_DIR}/airflow_snowflake_dag.py"

if [ ! -f "$DAG_SRC" ]; then
    fail "airflow_snowflake_dag.py not found in $SCRIPT_DIR. Make sure both files are in the same folder."
fi

cp "${DAG_SRC}" "${AIRFLOW_HOME}/dags/"
ok "DAG copied to ${AIRFLOW_HOME}/dags/airflow_snowflake_dag.py"

# ═══════════════════════════════════════════════════════════════
step "9/9" "Creating Airflow connections"
# ═══════════════════════════════════════════════════════════════

# Snowflake connection
airflow connections delete snowflake_default 2>/dev/null || true
airflow connections add snowflake_default \
    --conn-type snowflake \
    --conn-host "${SNOWFLAKE_ACCOUNT}.snowflakecomputing.com" \
    --conn-login "${SNOWFLAKE_USER}" \
    --conn-password "${SNOWFLAKE_PASSWORD}" \
    --conn-extra "{\"account\": \"${SNOWFLAKE_ACCOUNT}\", \"warehouse\": \"MSBA405_WH\", \"database\": \"MSBA405_DB\", \"role\": \"SYSADMIN\"}"
ok "snowflake_default connection created"

# GCP connection (used only to read the _LATEST marker from GCS)
airflow connections delete google_cloud_default 2>/dev/null || true
airflow connections add google_cloud_default \
    --conn-type google_cloud_platform \
    --conn-extra "{\"project\": \"${GCP_PROJECT}\", \"key_path\": \"${GCP_KEYFILE_PATH}\"}"
ok "google_cloud_default connection created"

# ═══════════════════════════════════════════════════════════════
# Done — print next steps
# ═══════════════════════════════════════════════════════════════
echo ""
echo "========================================================"
echo "  SETUP COMPLETE"
echo "========================================================"
echo ""
echo "Values collected during this run:"
echo "  SNOWFLAKE_ACCOUNT  = $SNOWFLAKE_ACCOUNT"
echo "  SNOWFLAKE_USER     = $SNOWFLAKE_USER"
echo "  GCP_PROJECT        = $GCP_PROJECT"
echo "  GCP_KEYFILE_PATH   = $GCP_KEYFILE_PATH"
echo "  GCS_JAR_PATH       = $GCS_JAR_PATH"
echo "  Python version     = $PYTHON_FULL_VERSION"
echo "  spark-submit       = $SPARK_SUBMIT_PATH"
echo ""
echo "========================================================"
echo "  NEXT STEPS (do these before running the pipeline)"
echo "========================================================"
echo ""
echo "1. Open airflow_snowflake_dag.py in a text editor and"
echo "   update these 5 values in the CONFIGURATION block:"
echo ""
echo "     GCS_BUCKET            = \"your-bucket-name\""
echo "     GCP_PROJECT           = \"$GCP_PROJECT\""
echo "     PIPELINE_SCRIPT_PATH  = \"$SCRIPT_DIR/pipeline.py\""
echo "     GCS_CONNECTOR_JAR_PATH= \"$GCS_JAR_PATH\""
echo "     GCP_KEYFILE_PATH      = \"$GCP_KEYFILE_PATH\""
echo ""
echo "3. Start Airflow — open new terminal windows:"
echo "     source ~/airflow_venv/bin/activate"
echo "     export AIRFLOW_HOME=~/airflow"
echo "     airflow standalone"
echo ""
echo "4. Open a third terminal and run the pipeline:"
echo "     source ~/airflow_venv/bin/activate"
echo "     export AIRFLOW_HOME=~/airflow"
echo "     bash run_pipeline.sh"
echo ""
echo "   Or open the Airflow UI at: http://localhost:8080"
echo "   Login: admin / admin"
echo ""
