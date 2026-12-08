"""STEP 1 - redis-server topic -> console (customer email + birth year).

Run:  scripts/submit.sh sparkpyrediskafkastreamtoconsole.py redis-kafka
Rubric: "Outputs a log which contains customer birth year information in a console output format"
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, to_json, col, unbase64, base64, split, expr, struct
from pyspark.sql.types import StructField, StructType, StringType, BooleanType, ArrayType, DateType, FloatType

# TODO [1.1] StructType for the redis-server envelope (key, existType, Ch, Incr, zSetEntries[element, Score]).
#            Parse only ONE of zSetEntries / zsetEntries (the source emits both).

# TODO [1.2] StructType for the Customer JSON: customerName, email, phone, birthDay.

# TODO [1.3] Create the SparkSession and set log level to WARN.

# TODO [1.4] readStream from Kafka (kafka:19092), topic "redis-server", startingOffsets "earliest".

# TODO [1.5] Cast "value" to STRING.

# TODO [1.6] from_json with the [1.1] schema -> temp view "RedisSortedSet".

# TODO [1.7] SQL on the view: take zSetEntries[0].element as "encodedCustomer".
#            Not every Redis write is a Customer - drop rows where it is null.

# TODO [1.8] Base64-decode encodedCustomer -> string column "customer" (unbase64 + cast).

# TODO [1.9] from_json with the [1.2] schema -> temp view "CustomerRecords".
#            Select email + birthDay as emailAndBirthDayStreamingDF, keeping only rows where both are not null.

# TODO [1.10] Split birthDay on "-" and keep index 0 as birthYear.
#             Select email, birthYear -> emailAndBirthYearStreamingDF.

# TODO [1.11] writeStream emailAndBirthYearStreamingDF to the console, outputMode append, truncate False,
#             then awaitTermination().
#             Expected:  | email | birthYear |   e.g. Gail.Spencer@test.com | 1963
