package com.stedi.humanbalance.source;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

/** Where streaming records come from. Returned datasets have a single string column named {@code value}. */
public interface StreamSource {

    Dataset<Row> read(String topic);
}
