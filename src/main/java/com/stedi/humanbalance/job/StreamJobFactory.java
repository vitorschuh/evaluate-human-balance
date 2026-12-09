package com.stedi.humanbalance.job;

import com.stedi.humanbalance.config.AppConfig;
import com.stedi.humanbalance.sink.ConsoleSink;
import com.stedi.humanbalance.sink.KafkaSink;
import com.stedi.humanbalance.source.KafkaSource;
import com.stedi.humanbalance.source.StreamSource;
import org.apache.spark.sql.SparkSession;

/** Factory: the only place that knows which source, sink and topics each job uses. */
public final class StreamJobFactory {

    private final StreamSource source;
    private final AppConfig config;

    public StreamJobFactory(SparkSession spark, AppConfig config) {
        this(new KafkaSource(spark, config), config);
    }

    /** Lets tests inject a fake source. */
    public StreamJobFactory(StreamSource source, AppConfig config) {
        this.source = source;
        this.config = config;
    }

    public StreamJob create(JobType type) {
        switch (type) {
            case REDIS_BIRTH_YEAR_CONSOLE:
                return new RedisBirthYearConsoleJob(source, new ConsoleSink(), config.redisTopic());
            case RISK_SCORE_CONSOLE:
                return new RiskScoreConsoleJob(source, new ConsoleSink(), config.eventsTopic());
            case RISK_JOIN_KAFKA:
                return new RiskJoinKafkaJob(
                        source, new KafkaSink(config, config.riskTopic()),
                        config.redisTopic(), config.eventsTopic());
            default:
                throw new IllegalArgumentException("Unsupported job: " + type);
        }
    }
}
