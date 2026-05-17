#!/usr/bin/env bash
# =============================================================
# run_pipeline.sh
# MSBA 405 — Single-command pipeline trigger
#
# Usage:
#   bash run_pipeline.sh
#
# This triggers the Airflow DAG which automatically:
#   1. Runs spark-submit locally (reads raw data from GCS,
#      writes Parquet output back to GCS)
#   2. Loads the GCS Parquet output into Snowflake staging
#   3. Builds the star-schema (3 dim tables + fact table)
#   4. Runs data quality checks
#   5. Rolls back all Snowflake tables on any failure
#
# Prerequisites (done once via setup_airflow.sh):
#   - Airflow webserver running on port 8080
#   - Airflow scheduler running
#   - All config constants set in airflow_snowflake_dag.py
# =============================================================

set -euo pipefail

DAG_ID="msba405_yelp_weather_snowflake"
POLL_INTERVAL=20     # seconds between status polls
MAX_WAIT=10800       # 3-hour timeout (Spark on large datasets can be slow)

GREEN="\033[0;32m"; RED="\033[0;31m"; YELLOW="\033[1;33m"; CYAN="\033[0;36m"; NC="\033[0m"

echo -e "${CYAN}"
echo "╔═══════════════════════════════════════════════════════╗"
echo "║   MSBA 405 — Yelp + Weather Pipeline Runner           ║"
echo "╚═══════════════════════════════════════════════════════╝"
echo -e "${NC}"

# ── Check Airflow is available ────────────────────────────────
echo -e "${YELLOW}[1/3] Verifying Airflow...${NC}"
if ! airflow version &>/dev/null; then
  echo -e "${RED}ERROR: 'airflow' command not found.${NC}"
  echo "       Activate your virtual environment first:"
  echo "       source ~/airflow_venv/bin/activate"
  echo "       export AIRFLOW_HOME=~/airflow"
  exit 1
fi
echo -e "${GREEN}      Airflow OK — $(airflow version)${NC}"

# ── Unpause DAG ───────────────────────────────────────────────
echo -e "${YELLOW}[2/3] Unpausing DAG '${DAG_ID}'...${NC}"
airflow dags unpause "${DAG_ID}" 2>/dev/null || true

# ── Trigger DAG ───────────────────────────────────────────────
echo -e "${YELLOW}[3/3] Triggering DAG...${NC}"
RUN_ID="manual__$(date -u +%Y-%m-%dT%H:%M:%S)"
airflow dags trigger --run-id "${RUN_ID}" "${DAG_ID}"
echo -e "${GREEN}      DAG triggered. Run ID: ${RUN_ID}${NC}"
echo ""
echo -e "Monitor in the Airflow UI: ${CYAN}http://localhost:8080${NC}"
echo ""

# ── Poll for completion ───────────────────────────────────────
echo -e "${YELLOW}Polling every ${POLL_INTERVAL}s (timeout ${MAX_WAIT}s = 3 hours)...${NC}"
echo -e "${YELLOW}Note: The Spark stage alone typically takes 30-90 minutes.${NC}"
echo ""
elapsed=0

while [ $elapsed -lt $MAX_WAIT ]; do
  sleep $POLL_INTERVAL
  elapsed=$((elapsed + POLL_INTERVAL))

  STATE=$(airflow dags state "${DAG_ID}" "${RUN_ID}" 2>/dev/null || echo "unknown")
  MINS=$((elapsed / 60))
  SECS=$((elapsed % 60))
  printf "  [%02dm%02ds] Run state: ${CYAN}%s${NC}\n" $MINS $SECS "$STATE"

  case "$STATE" in
    success)
      echo ""
      echo -e "${GREEN}╔═══════════════════════════════════════════════════════╗${NC}"
      echo -e "${GREEN}║   ✅  PIPELINE COMPLETED SUCCESSFULLY                  ║${NC}"
      echo -e "${GREEN}╚═══════════════════════════════════════════════════════╝${NC}"
      echo ""
      echo "Snowflake star schema is ready:"
      echo "  MSBA405_DB.ANALYTICS.FACT_REVIEWS"
      echo "  MSBA405_DB.ANALYTICS.DIM_DATE"
      echo "  MSBA405_DB.ANALYTICS.DIM_BUSINESS"
      echo "  MSBA405_DB.ANALYTICS.DIM_WEATHER_STATION"
      echo ""
      echo "Connect Tableau to Snowflake (see README Section 9)."
      exit 0
      ;;
    failed)
      echo ""
      echo -e "${RED}╔═══════════════════════════════════════════════════════╗${NC}"
      echo -e "${RED}║   ❌  PIPELINE FAILED                                  ║${NC}"
      echo -e "${RED}╚═══════════════════════════════════════════════════════╝${NC}"
      echo ""
      echo "If the failure was in a Snowflake task, the rollback task"
      echo "ran automatically and dropped all partial tables."
      echo ""
      echo "Check task logs at: http://localhost:8080/dags/${DAG_ID}/runs"
      exit 1
      ;;
    running|queued)
      ;;
    *)
      echo -e "  ${YELLOW}State '${STATE}' — continuing to poll...${NC}"
      ;;
  esac
done

echo -e "${RED}TIMEOUT: Pipeline did not complete within 3 hours.${NC}"
echo "Check http://localhost:8080 for current status."
exit 2
