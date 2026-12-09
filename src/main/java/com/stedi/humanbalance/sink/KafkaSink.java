package com.stedi.humanbalance.sink;

import com.stedi.humanbalance.config.AppConfig;
import java.util.concurrent.TimeoutException;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.streaming.StreamingQuery;

/** Writes the {@code value} column to a Kafka topic. The checkpoint location is mandatory for this sink. */
public final class KafkaSink implements StreamSink {

    private final String bootstrapServers;
    private final String topic;
    private final String checkpointDir;

    public KafkaSink(AppConfig config, String topic) {
        this.bootstrapServers = config.bootstrapServers();
        this.topic = topic;
        this.checkpointDir = config.checkpointDir();
    }

    @Override
    public StreamingQuery start(Dataset<Row> data) {
        try {
            return data.writeStream()
                    .format("kafka")
                    .option("kafka.bootstrap.servers", bootstrapServers)
                    .option("topic", topic)
                    .option("checkpointLocation", checkpointDir)
                    .outputMode("append")
                    .start();
        } catch (TimeoutException e) {
            throw new StreamStartException("Could not start the Kafka sink for topic " + topic, e);
        }
    }
}
