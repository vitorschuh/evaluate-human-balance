package com.stedi.humanbalance.job;

import com.stedi.humanbalance.sink.StreamSink;
import com.stedi.humanbalance.source.StreamSource;
import com.stedi.humanbalance.transform.RedisCustomerTransforms;
import org.apache.spark.sql.streaming.StreamingQuery;

/** redis-server -> (email, birthYear) on the console. */
public final class RedisBirthYearConsoleJob implements StreamJob {

    private final StreamSource source;
    private final StreamSink sink;
    private final String redisTopic;

    public RedisBirthYearConsoleJob(StreamSource source, StreamSink sink, String redisTopic) {
        this.source = source;
        this.sink = sink;
        this.redisTopic = redisTopic;
    }

    @Override
    public StreamingQuery start() {
        return sink.start(RedisCustomerTransforms.toEmailAndBirthYear(source.read(redisTopic)));
    }
}
