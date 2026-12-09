"""STEP 3 - join birth year (redis-server) with risk score (stedi-events) and sink to Kafka for the STEDI graph.

Run:  scripts/submit.sh sparkpykafkajoin.py kafkajoin
Rubric (all in THIS file): two streaming sources, JSON + Base64 parsing, join, Kafka JSON sink,
runs continuously (awaitTermination), no errors in spark/logs/kafkajoin.log.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json,
    col
)
from pyspark.sql.types import (
    StructField,
    StructType,
    StringType,
    FloatType,
    ArrayType,
    BooleanType,
)
from textwrap import dedent

schema_redis_server = StructType(
    [
        StructField("key", StringType()),
        StructField("existType", StringType()),
        StructField("ch", BooleanType()),
        StructField("incr", BooleanType()),
        StructField(
            "zSetEntries",
            ArrayType(
                StructType(
                    [
                        StructField("element", StringType()),
                        StructField("score", FloatType()),
                    ]
                )
            ),
        ),
    ]
)

schema_customer = StructType(
    [
        StructField("email", StringType()),
        StructField("birthDay", StringType()),
    ]
)
schema_stedi_events = StructType(
    [
        StructField("customer", StringType()),
        StructField("score", FloatType()),
        StructField("riskDate", StringType()),
    ]
)

spark_session = SparkSession.builder.appName("StediKafkaJoinApp").getOrCreate()
spark_session.sparkContext.setLogLevel("WARN")

spark_session.readStream.format("kafka").option(
    "kafka.bootstrap.servers", "kafka:19092"
).option("subscribe", "redis-server").option(
    "startingOffsets", "earliest"
).load().selectExpr(
    "CAST(value AS STRING)"
).withColumn(
    "value", from_json(col("value"), schema_redis_server)
).select(
    col("value.*")
).createOrReplaceTempView(
    "RedisSortedSet"
)

spark_session.sql(dedent("""
    SELECT zSetEntries[0].element AS encodedCustomer
    FROM RedisSortedSet
    WHERE zSetEntries[0].element IS NOT NULL
    """)).createOrReplaceTempView("EncodedCustomerRecords")

spark_session.sql(dedent("""
    SELECT CAST(unbase64(encodedCustomer) AS STRING) AS customer
    FROM EncodedCustomerRecords
    """)).withColumn(
    "customer", from_json(col("customer"), schema_customer)
).select(col("customer.*")).createOrReplaceTempView("CustomerRecords")

spark_session.sql(dedent("""
    SELECT email, split(birthDay, '-')[0] AS birthYear
    FROM CustomerRecords
    WHERE email IS NOT NULL AND birthDay IS NOT NULL
    """)).createOrReplaceTempView("emailAndBirthYear")

spark_session.readStream.format("kafka").option(
    "kafka.bootstrap.servers", "kafka:19092"
).option("subscribe", "stedi-events").option(
    "startingOffsets", "earliest"
).load().selectExpr(
    "CAST(value AS STRING)"
).withColumn(
    "value", from_json(col("value"), schema_stedi_events)
).select(
    col("value.*")
).createOrReplaceTempView(
    "CustomerRisk"
)

spark_session.sql(dedent("""
    SELECT customer, score FROM CustomerRisk
    """)).createOrReplaceTempView("emailAndRiskScore")

spark_session.sql(dedent("""
    SELECT
        r.customer,
        r.score,
        b.email,
        b.birthYear
    FROM emailAndRiskScore r
    JOIN emailAndBirthYear b
        ON r.customer = b.email
    """)).createOrReplaceTempView("riskScoreByBirthYear")

spark_session.sql(dedent("""
    SELECT to_json(struct(
        customer,
        CAST(score AS STRING) AS score,
        email,
        birthYear
    )) AS value
    FROM riskScoreByBirthYear
    """)).createOrReplaceTempView("kafkaSinkDF")

spark_session.sql(dedent("""
    SELECT * FROM kafkaSinkDF
    """)).writeStream.format("kafka").option(
    "kafka.bootstrap.servers", "kafka:19092"
).option(
    "topic", "customer-risk"
).option(
    "checkpointLocation", "/home/workspace/spark/checkpoints/kafkajoin"
).outputMode(
    "append"
).start().awaitTermination()
