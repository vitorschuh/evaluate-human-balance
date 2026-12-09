#!/usr/bin/env bash
# Submit a job from the built jar to the Spark cluster running in docker compose.
#
#   scripts/submit.sh <job> [log-name]
#
# Jobs: redis-birth-year-console | risk-score-console | risk-join-kafka
#
# Examples:
#   scripts/submit.sh redis-birth-year-console redis-kafka
#   scripts/submit.sh risk-join-kafka kafkajoin
#
# Build first: mvn package   (creates target/human-balance.jar)
# Console output is mirrored to spark/logs/<log-name>.log.
set -euo pipefail
cd "$(dirname "$0")/.."

job="${1:?usage: scripts/submit.sh <job> [log-name]}"
log="${2:-${job}}"
jar="target/human-balance.jar"

[ -f "${jar}" ] || { echo "${jar} not found. Run: mvn package" >&2; exit 1; }
mkdir -p spark/logs

# Ctrl+C only kills the local `docker compose exec` client; the driver keeps
# running inside the container and hogs the worker's cores. Kill it explicitly.
cleanup() {
  docker compose exec -T spark pkill -f "human-balance.jar ${job}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

docker compose exec -T spark /opt/spark/bin/spark-submit \
  --master spark://spark:7077 \
  --class com.stedi.humanbalance.App \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0 \
  "/home/workspace/${jar}" "${job}" 2>&1 | tee "spark/logs/${log}.log"
