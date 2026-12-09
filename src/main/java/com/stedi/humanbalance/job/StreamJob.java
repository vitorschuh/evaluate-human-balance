package com.stedi.humanbalance.job;

import org.apache.spark.sql.streaming.StreamingQuery;

/** A streaming pipeline. {@link #start()} wires source -> transforms -> sink and returns the running query. */
public interface StreamJob {

    StreamingQuery start();
}
