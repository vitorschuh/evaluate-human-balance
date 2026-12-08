#!/usr/bin/env bash
# Drop streaming checkpoints so a job re-reads its Kafka topics from "earliest".
set -euo pipefail
cd "$(dirname "$0")/.."
rm -rf spark/checkpoints
echo "checkpoints removed"
