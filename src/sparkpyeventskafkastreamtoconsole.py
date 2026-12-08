"""STEP 2 - stedi-events topic -> console (customer email + risk score).

Run:  scripts/submit.sh sparkpyeventskafkastreamtoconsole.py eventstream
Rubric: "Outputs a log which contains customer risk information in a console output format"
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, to_json, col, unbase64, base64, split, expr, struct
from pyspark.sql.types import StructField, StructType, StringType, BooleanType, ArrayType, DateType, FloatType

# TODO [2.1] StructType for the stedi-events JSON: customer (string), score (float), riskDate (string/date).
#            The payload is plain JSON - NOT base64 encoded.

# TODO [2.2] Create the SparkSession and set log level to WARN.

# TODO [2.3] readStream from Kafka (kafka:19092), topic "stedi-events", startingOffsets "earliest".

# TODO [2.4] Cast "value" to STRING.

# TODO [2.5] from_json with the [2.1] schema -> temp view "CustomerRisk".

# TODO [2.6] SQL on the view: select customer, score -> customerRiskStreamingDF.

# TODO [2.7] writeStream customerRiskStreamingDF to the console, outputMode append, truncate False,
#            then awaitTermination().
#            Expected:  | customer | score |   e.g. Spencer.Davis@test.com | 8.0
