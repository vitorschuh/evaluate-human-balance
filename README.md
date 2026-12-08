# STEDI Human Balance Analytics — Spark Streaming

Real-time pipeline for the STEDI fall-risk graph (Udacity Data Streaming Nanodegree, course 2 project).

```
STEDI app ──▶ Redis ──▶ redis-source ──▶ Kafka[redis-server] ─┐
                                                              ├─▶ Spark join ──▶ Kafka[customer-risk] ──▶ STEDI graph
STEDI app ───────────────────────────▶ Kafka[stedi-events] ───┘
```

## Setup

```bash
docker compose up -d          # redis, zookeeper, kafka, kafka-setup, redis-source, stedi, spark, spark-worker-1
docker compose ps             # all Up (kafka-setup exits 0 after creating the topics)
```

- STEDI app: <http://localhost:4567> · Spark master UI: <http://localhost:8080>
- Topics (created by `kafka-setup`): `redis-server`, `stedi-events`, `customer-risk`
- `docker-compose.yaml` uses public replacements for the original `gcr.io/simulation-images/*` and
  `bitnami/spark` images, which are no longer pullable. Banking/trucking simulations were dropped (unused here).
- **Tip:** open STEDI and toggle the simulation ON early. Customers appear immediately, but risk scores
  take ~4 min each, so data accumulates while you code.

## Layout

| Path | What |
|---|---|
| `src/` | The three graded PySpark scripts (TODOs to implement) |
| `src/optional/` | Stand-out scripts (risk score calculation / quality) |
| `scripts/submit.sh` | `scripts/submit.sh <script.py> [log-name]` → runs on the cluster, tees to `spark/logs/` |
| `scripts/save-spark-logs.sh` | Dumps master/worker logs and checks the "Successfully registered" line |
| `spark/logs/` | Log evidence for the rubric |
| `screenshots/` | Graph screenshots for the rubric |
| `stedi-application/application.conf` | STEDI config incl. `kafka.riskTopic` |

## Roadmap (implement iteratively — TODOs are numbered inside each file)

- [ ] **Step 0 — Environment**: `docker compose up -d`, toggle the simulation, run `scripts/save-spark-logs.sh`
- [ ] **Step 1 — `src/sparkpyrediskafkastreamtoconsole.py`** (TODO 1.1–1.11): redis-server → Base64 + JSON → `email | birthYear` on console
- [ ] **Step 2 — `src/sparkpyeventskafkastreamtoconsole.py`** (TODO 2.1–2.7): stedi-events → JSON → `customer | score` on console
- [ ] **Step 3 — `src/sparkpykafkajoin.py`** (TODO 3.1–3.11): join + JSON sink to `customer-risk`, runs continuously
- [ ] **Step 4 — Evidence**: graph updating, ≥ 2 screenshots with different data points, logs saved
- [ ] **Step 5 — Stand out (optional)**: `src/optional/` risk score from `RapidStepTest` sorted set

## Rubric → where it is satisfied

| Rubric item | Where | Evidence |
|---|---|---|
| Worker registers with master | cluster up | `spark/logs/spark-*Worker-1-*.out` contains `Successfully registered with master spark` |
| App runs on cluster, no errors | `scripts/submit.sh` uses `--master spark://spark:7077` | `spark/logs/kafkajoin.log` has no Python/Java/Scala errors |
| Continuous output of risk scores | Step 3 | ≥ 2 screenshots in `screenshots/` with different data points |
| Doesn't exit prematurely | TODO 3.11 | `.awaitTermination()` on the Kafka sink |
| Consumes `redis-server` / `stedi-events` | TODO 3.3 / 3.7 | streaming DataFrames from Kafka |
| Parses JSON + Base64 | TODO 3.4–3.5 | `from_json`, `unbase64` |
| Two distinct DataFrames, joined | TODO 3.6 / 3.8 / 3.9 | `emailAndBirthYear`, `emailAndRiskScore` → `riskScoreByBirthYear` |
| Sink to Kafka as JSON | TODO 3.10–3.11 | topic from `application.conf`; `{"customer","score","email","birthYear"}` |
| Console log: risk | Step 2 | `spark/logs/eventstream.log` |
| Console log: birth year | Step 1 | `spark/logs/redis-kafka.log` |

## Running a step

```bash
scripts/submit.sh sparkpyrediskafkastreamtoconsole.py redis-kafka
scripts/submit.sh sparkpyeventskafkastreamtoconsole.py eventstream
scripts/submit.sh sparkpykafkajoin.py kafkajoin
```

Changed the join job? `scripts/reset-checkpoints.sh` before re-running so it reads from `earliest` again.

## Optional: risk score from step tests

Listen to `redis-server`, decode the `RapidStepTest` sorted set, and for each customer's last 4 tests compute
`(avg(duration of tests 3,4) − avg(duration of tests 1,2)) / 1000` (rounded to 2 decimals; most recent = 1).
Negative when step time is going down. Compare side by side with the score STEDI emits on `stedi-events`.
