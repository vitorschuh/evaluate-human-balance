#!/usr/bin/env bash
# Submit a PySpark script from src/ to the Spark cluster running in docker compose.
#
#   scripts/submit.sh <script.py> [log-name]
#
# Examples:
#   scripts/submit.sh sparkpyrediskafkastreamtoconsole.py redis-kafka
#   scripts/submit.sh sparkpykafkajoin.py kafkajoin
#
# Console output is mirrored to spark/logs/<log-name>.log (rubric evidence).
set -euo pipefail
cd "$(dirname "$0")/.."

script="${1:?usage: scripts/submit.sh <script.py> [log-name]}"
log="${2:-${script%.py}}"
mkdir -p spark/logs

# Ctrl+C only kills the local `docker compose exec` client; the driver keeps
# running inside the container and hogs the worker's cores. Kill it explicitly.
cleanup() {
  docker compose exec -T spark pkill -f "src/${script}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

docker compose exec -T spark /opt/spark/bin/spark-submit \
  --master spark://spark:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0 \
  "/home/workspace/src/${script}" 2>&1 | tee "spark/logs/${log}.log"
