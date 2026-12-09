package com.stedi.humanbalance.job;

import com.stedi.humanbalance.sink.StreamSink;
import com.stedi.humanbalance.source.StreamSource;
import com.stedi.humanbalance.transform.RedisCustomerTransforms;
import com.stedi.humanbalance.transform.RiskEventTransforms;
import com.stedi.humanbalance.transform.RiskJoinTransforms;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.streaming.StreamingQuery;

/** Joins birth year (redis-server) with risk score (stedi-events) and publishes JSON to the risk topic. */
public final class RiskJoinKafkaJob implements StreamJob {

    private final StreamSource source;
    private final StreamSink sink;
    private final String redisTopic;
    private final String eventsTopic;

    public RiskJoinKafkaJob(StreamSource source, StreamSink sink, String redisTopic, String eventsTopic) {
        this.source = source;
        this.sink = sink;
        this.redisTopic = redisTopic;
        this.eventsTopic = eventsTopic;
    }

    @Override
    public StreamingQuery start() {
        Dataset<Row> birthYears = RedisCustomerTransforms.toEmailAndBirthYear(source.read(redisTopic));
        Dataset<Row> riskScores = RiskEventTransforms.toCustomerAndScore(source.read(eventsTopic));
        Dataset<Row> joined = RiskJoinTransforms.joinByEmail(riskScores, birthYears);
        return sink.start(RiskJoinTransforms.toKafkaPayload(joined));
    }
}
