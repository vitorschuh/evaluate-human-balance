package com.stedi.humanbalance.sink;

import java.util.concurrent.TimeoutException;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.streaming.StreamingQuery;

/** Prints every micro-batch to the console (append mode, no truncation). */
public final class ConsoleSink implements StreamSink {

    @Override
    public StreamingQuery start(Dataset<Row> data) {
        try {
            return data.writeStream()
                    .outputMode("append")
                    .format("console")
                    .option("truncate", "false")
                    .start();
        } catch (TimeoutException e) {
            throw new StreamStartException("Could not start the console sink", e);
        }
    }
}
