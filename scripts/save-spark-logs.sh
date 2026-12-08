#!/usr/bin/env bash
# Save the Spark startup logs required by the rubric into spark/logs/.
# (The Worker-1-<hostname>.out file is written there by Spark itself.)
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose logs --no-color spark > spark/logs/spark-master.log 2>&1
docker compose logs --no-color spark-worker-1 > spark/logs/spark-worker.log 2>&1
echo "--- worker registration check ---"
grep -h "Successfully registered with master" spark/logs/*Worker*.out spark/logs/spark-worker.log | tail -1 \
  || echo "NOT FOUND - worker did not register with the master"
