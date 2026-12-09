package com.stedi.humanbalance.job;

import com.stedi.humanbalance.sink.StreamSink;
import com.stedi.humanbalance.source.StreamSource;
import com.stedi.humanbalance.transform.RiskEventTransforms;
import org.apache.spark.sql.streaming.StreamingQuery;

/** stedi-events -> (customer, score) on the console. */
public final class RiskScoreConsoleJob implements StreamJob {

    private final StreamSource source;
    private final StreamSink sink;
    private final String eventsTopic;

    public RiskScoreConsoleJob(StreamSource source, StreamSink sink, String eventsTopic) {
        this.source = source;
        this.sink = sink;
        this.eventsTopic = eventsTopic;
    }

    @Override
    public StreamingQuery start() {
        return sink.start(RiskEventTransforms.toCustomerAndScore(source.read(eventsTopic)));
    }
}
