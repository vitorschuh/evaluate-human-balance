"""STEP 2 - stedi-events topic -> console (customer email + risk score).

Run:  scripts/submit.sh sparkpyeventskafkastreamtoconsole.py eventstream
Rubric: "Outputs a log which contains customer risk information in a console output format"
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
)
from textwrap import dedent

schema_stedi_events = StructType(
    [
        StructField("customer", StringType()),
        StructField("score", FloatType()),
        StructField("riskDate", StringType()),
    ]
)

spark_session = SparkSession.builder.appName(
    "StediEventsKafkaStreamToConsoleApp"
).getOrCreate()
spark_session.sparkContext.setLogLevel("WARN")

streaming_df = (
    spark_session.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:19092")
    .option("subscribe", "stedi-events")
    .option("startingOffsets", "earliest")
    .load()
)

streaming_df = streaming_df.selectExpr("CAST(value AS STRING)")

streaming_df.withColumn("value", from_json(col("value"), schema_stedi_events)).select(
    col("value.*")
).createOrReplaceTempView("CustomerRisk")

spark_session.sql(dedent("""
    SELECT customer, score FROM CustomerRisk
    """)).createOrReplaceTempView("customerRiskStreamingDF")

streaming_df = spark_session.sql("SELECT * FROM customerRiskStreamingDF")

streaming_df.writeStream.outputMode("append").format("console").option(
    "truncate", "false"
).start().awaitTermination()
