# STEDI Human Balance Analytics (Spark Streaming)

Real-time pipeline for the STEDI fall-risk graph (Udacity Data Streaming Nanodegree, course 2 capstone).
Spark reads the birth year (Redis, via Kafka) and the risk score (Kafka), joins them by email and publishes the result to `customer-risk`, which feeds the graph.

![Architecture](docs/architecture/architecture.png)

Editable source: `docs/architecture/architecture.excalidraw` (spec: `architecture.spec.json`).

## Layout

```
docker-compose.yaml          full stack
stedi-application/           STEDI application.conf
pom.xml                      Maven build (Java 11, Spark 3.3.0)
src/main/java/...            application code, see "Code structure"
src/test/java/...            unit tests
scripts/                     submit.sh, save-spark-logs.sh, reset-checkpoints.sh
spark/logs/                  evidence (logs)
screenshots/                 evidence (graph)
docs/architecture/           diagram (.excalidraw, .spec.json, .png)
```

## Run it

Requirements: Docker with Compose v2, JDK 11+ and Maven 3.9+, and `jq` (optional, to inspect messages).

```bash
# 1. Start the stack (redis, zookeeper, kafka, kafka-setup, redis-source, stedi, spark, spark-worker-1)
docker compose up -d
docker compose ps                  # all Up; kafka-setup ends as Exited (0) after creating the topics

# 2. Generate data: open http://localhost:4567, log in and turn the simulation toggle ON
#    (30 customers appear immediately; each risk score takes ~4 min)

# 3. Build the jar (runs the unit tests) -> target/human-balance.jar
mvn package

# 4. Run one job at a time (the worker has only 3 cores). Ctrl+C to stop.
scripts/submit.sh redis-birth-year-console redis-kafka   # email | birthYear
scripts/submit.sh risk-score-console eventstream         # customer | score
scripts/submit.sh risk-join-kafka kafkajoin              # join -> customer-risk

# 5. Check the join output and the graph (http://localhost:4567)
docker compose exec -T kafka kafka-console-consumer --bootstrap-server kafka:19092 \
  --topic customer-risk --from-beginning --max-messages 3 --timeout-ms 20000 2>/dev/null | jq .

# 6. Save the cluster logs
scripts/save-spark-logs.sh
```

- UIs: STEDI <http://localhost:4567> · Spark master <http://localhost:8080>
- To rerun the join from scratch: `scripts/reset-checkpoints.sh` first.
- Settings (topics, brokers, checkpoint dir) come from env vars, see `AppConfig`.

## Code structure

One package per responsibility, all under `src/main/java/com/stedi/humanbalance/`:

| Package | Role |
|---|---|
| `App` | Entry point: `App <job>`; builds the session and runs the job until stopped |
| `config` | `AppConfig`: topics, brokers and checkpoint dir (defaults + env overrides) |
| `schema` | `Schemas`: JSON schemas of the Redis envelope, Customer and risk event |
| `source` | `StreamSource` / `KafkaSource`: topic -> stream with a string `value` column |
| `transform` | Pure `Dataset -> Dataset` steps, one per method (parse, decode, filter, join, payload) |
| `sink` | `StreamSink` / `ConsoleSink` / `KafkaSink` |
| `job` | `StreamJob` implementations and `StreamJobFactory`, which wires source + transforms + sink per `JobType` |

Flow of `risk-join-kafka`: `KafkaSource` (2 topics) -> `RedisCustomerTransforms` / `RiskEventTransforms` -> `RiskJoinTransforms` (join + JSON payload) -> `KafkaSink`.

Tests (`mvn test`) cover config, job lookup, the factory, and every transform on small in-memory datasets.

## Environment fixes

The Udacity workspace did not start as shipped:

- **Dead images** (`gcr.io/simulation-images/*`, `bitnami/spark`): replaced with public ones (`stedi/redis-source:1.0`, `scmurdock/stedi:latest`, `stedi/spark:3.3.0`). Unused banking/trucking simulations removed.
- **STEDI config pointed to `localhost`**: mounted `stedi-application/application.conf` (Redis `redis:6379`, Kafka `kafka:19092`, `riskTopic=customer-risk`).
- **Missing topics**: one-shot `kafka-setup` creates `redis-server`, `stedi-events`, `customer-risk`.
- **Submit scripts** (Bitnami paths, `_` container names, Kafka package 3.0.0): replaced by `scripts/submit.sh`, which also kills the job on `Ctrl+C`.
- **amd64-only STEDI image**: `platform: linux/amd64` (emulated on Apple Silicon).
- **Data**: `redis-source` republishes every Redis write, so non-Customer rows are filtered; the JSON uses lowercase `ch`/`incr`/`score` (the starter comments say otherwise).

## Evidence

Captured with the original PySpark version of the jobs (submitted and approved); the Java refactor keeps the same behavior and output format.

| Rubric item | Where |
|---|---|
| Worker registered with master | `spark/logs/spark-worker.log` and `spark/logs/spark-spark-org.apache.spark.deploy.worker.Worker-1-*.out` (`Successfully registered with master`) |
| Master log | `spark/logs/spark-master.log` |
| Console output: birth year | `spark/logs/redis-kafka.log` (Step 1) |
| Console output: risk score | `spark/logs/eventstream.log` (Step 2) |
| Join + Kafka sink, no errors | `spark/logs/kafkajoin.log` (Step 3) |
| Graph with different data points | `screenshots/` |

## Evidence samples

**Graph** (`screenshots/`), two captures with different data points:

![Graph 1](screenshots/capture_1.png)
![Graph 2](screenshots/capture_2.png)

**Worker registered** (`spark/logs/spark-worker.log`):

```
spark-worker-1-1  | 26/12/09 01:46:56 INFO Worker: Successfully registered with master spark://c1ec43405162:7077
```

**Birth year** (`spark/logs/redis-kafka.log`, Step 1):

```
Batch: 0
+------------------------+---------+
|email                   |birthYear|
+------------------------+---------+
|Spencer.Davis@test.com  |1965     |
|Sean.Jefferson@test.com |1964     |
|Ashley.Sanchez@test.com |1963     |
```

**Risk score** (`spark/logs/eventstream.log`, Step 2):

```
Batch: 0
+------------------------+-----+
|customer                |score|
+------------------------+-----+
|Spencer.Davis@test.com  |16.5 |
|Sean.Jefferson@test.com |-7.5 |
|Ashley.Sanchez@test.com |-8.0 |
```

**Join job running on the cluster** (`spark/logs/kafkajoin.log`, Step 3, no errors):

```
INFO SparkContext: Submitted application: StediKafkaJoinApp
INFO StandaloneSchedulerBackend: Connected to Spark cluster with app ID app-20261209021319-0002
INFO StandaloneAppClient$ClientEndpoint: Executor updated: app-20261209021319-0002/0 is now RUNNING
```

**Join output** (topic `customer-risk`; the Kafka sink prints nothing to the console):

```json
{"customer":"Suresh.Mitra@test.com","score":"-4.0","email":"Suresh.Mitra@test.com","birthYear":"1958"}
{"customer":"Neeraj.Hansen@test.com","score":"-3.0","email":"Neeraj.Hansen@test.com","birthYear":"1960"}
{"customer":"Bobby.Smith@test.com","score":"-2.5","email":"Bobby.Smith@test.com","birthYear":"1950"}
```
