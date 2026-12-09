package com.stedi.humanbalance.source;

import com.stedi.humanbalance.config.AppConfig;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

/** Reads a Kafka topic as a stream and exposes the payload as a string {@code value} column. */
public final class KafkaSource implements StreamSource {

    private final SparkSession spark;
    private final AppConfig config;

    public KafkaSource(SparkSession spark, AppConfig config) {
        this.spark = spark;
        this.config = config;
    }

    @Override
    public Dataset<Row> read(String topic) {
        return spark.readStream()
                .format("kafka")
                .option("kafka.bootstrap.servers", config.bootstrapServers())
                .option("subscribe", topic)
                .option("startingOffsets", config.startingOffsets())
                .load()
                .selectExpr("CAST(value AS STRING) AS value");
    }
}
