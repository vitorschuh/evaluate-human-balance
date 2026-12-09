package com.stedi.humanbalance.sink;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.streaming.StreamingQuery;

/** Where a streaming dataset is written. */
public interface StreamSink {

    StreamingQuery start(Dataset<Row> data);
}
