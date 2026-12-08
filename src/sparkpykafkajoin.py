"""STEP 3 - join birth year (redis-server) with risk score (stedi-events) and sink to Kafka for the STEDI graph.

Run:  scripts/submit.sh sparkpykafkajoin.py kafkajoin
Rubric (all in THIS file): two streaming sources, JSON + Base64 parsing, join, Kafka JSON sink,
runs continuously (awaitTermination), no errors in spark/logs/kafkajoin.log.
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, to_json, col, unbase64, base64, split, expr, struct
from pyspark.sql.types import StructField, StructType, StringType, BooleanType, ArrayType, DateType, FloatType

# --- Schemas (reuse what you built in steps 1 and 2) ---------------------------------------------
# TODO [3.1] StructTypes: redis-server envelope, Customer record, stedi-events risk.

# --- Spark app -----------------------------------------------------------------------------------
# TODO [3.2] SparkSession + log level WARN.

# --- Source A: redis-server -> emailAndBirthYearStreamingDF --------------------------------------
# TODO [3.3] readStream "redis-server" (earliest) -> cast value to string -> from_json -> view RedisSortedSet.
# TODO [3.4] SQL: zSetEntries[0].element as encodedCustomer -> unbase64 -> customer JSON.
# TODO [3.5] from_json Customer -> view CustomerRecords -> email, birthDay (not null).
# TODO [3.6] birthYear = split(birthDay, "-")[0] -> emailAndBirthYearStreamingDF (email, birthYear).

# --- Source B: stedi-events -> emailAndRiskScoreStreamingDF --------------------------------------
# TODO [3.7] readStream "stedi-events" (earliest) -> cast value to string -> from_json -> view CustomerRisk.
# TODO [3.8] SQL: customer, score -> emailAndRiskScoreStreamingDF (rubric name: emailAndRiskScore).
#            Hint: rename customer -> email, or join on customer == email.

# --- Join ----------------------------------------------------------------------------------------
# TODO [3.9] riskScoreByBirthYear = emailAndRiskScore.join(emailAndBirthYear, on=email)
#            Expected columns: customer, score, email, birthYear.

# --- Kafka sink ----------------------------------------------------------------------------------
# TODO [3.10] Build "value" = to_json(struct(customer, score, email, birthYear)) as a string column.
#             Target JSON: {"customer":"...","score":"28.5","email":"...","birthYear":"1963"}
# TODO [3.11] writeStream format "kafka": kafka.bootstrap.servers=kafka:19092,
#             topic = riskTopic from stedi-application/application.conf (customer-risk),
#             checkpointLocation=/home/workspace/spark/checkpoints/kafkajoin (REQUIRED for the Kafka sink),
#             outputMode append, then .start().awaitTermination()  <- keeps the app alive (rubric).
