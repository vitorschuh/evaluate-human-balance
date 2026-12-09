"""STEP 1 - redis-server topic -> console (customer email + birth year).

Run:  scripts/submit.sh sparkpyrediskafkastreamtoconsole.py redis-kafka
Rubric: "Outputs a log which contains customer birth year information in a console output format"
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
    BooleanType,
    ArrayType,
    FloatType,
)
from textwrap import dedent

schema_envelope = StructType(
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

customer_schema = StructType(
    [
        StructField("customerName", StringType()),
        StructField("email", StringType()),
        StructField("phone", StringType()),
        StructField("birthDay", StringType()),
    ]
)

spark = SparkSession.builder.appName("RedisKafkaStreamToConsoleApp").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

streaming_df = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:19092")
    .option("subscribe", "redis-server")
    .option("startingOffsets", "earliest")
    .load()
)

streaming_df = streaming_df.selectExpr("CAST(value AS STRING)")

streaming_df.withColumn("value", from_json(col("value"), schema_envelope)).select(
    col("value.*")
).createOrReplaceTempView("RedisSortedSet")

spark.sql(dedent("""
    SELECT
        zSetEntries[0].element AS encodedCustomer
    FROM
        RedisSortedSet
    WHERE
        1=1
        AND zSetEntries[0].element IS NOT NULL
    """)).createOrReplaceTempView("EncodedCustomerRecords")

spark.sql(dedent("""
    SELECT
        CAST(unbase64(encodedCustomer) AS STRING) AS customer
    FROM
        EncodedCustomerRecords
    """)).withColumn(
    "customer", from_json(col("customer"), customer_schema)
).select(col("customer.*")).createOrReplaceTempView("CustomerRecords")

spark.sql(dedent("""
    SELECT
        email,
        birthDay
    FROM
        CustomerRecords
    WHERE
        1=1
        AND email IS NOT NULL
        AND birthDay IS NOT NULL
    """)).createOrReplaceTempView("EmailAndBirthDayStreamingDF")

spark.sql(dedent("""
    SELECT
        email,
        split(birthDay, '-')[0] AS birthYear
    FROM
        EmailAndBirthDayStreamingDF
    """)).createOrReplaceTempView("EmailAndBirthYearStreamingDF")

spark.sql(dedent("""
    SELECT
        email,
        birthYear
    FROM
        EmailAndBirthYearStreamingDF
    """)).writeStream.outputMode("append").format("console").option(
    "truncate", "false"
).start().awaitTermination()
