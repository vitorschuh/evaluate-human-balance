package com.stedi.humanbalance.job;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import com.stedi.humanbalance.config.AppConfig;
import com.stedi.humanbalance.source.StreamSource;
import org.junit.jupiter.api.Test;

class StreamJobFactoryTest {

    /** The factory only wires objects; it must not touch the source while creating jobs. */
    private static final StreamSource UNUSED_SOURCE = topic -> {
        throw new AssertionError("source must not be read at creation time");
    };

    private final StreamJobFactory factory = new StreamJobFactory(UNUSED_SOURCE, AppConfig.defaults());

    @Test
    void createsTheRedisBirthYearJob() {
        assertInstanceOf(RedisBirthYearConsoleJob.class, factory.create(JobType.REDIS_BIRTH_YEAR_CONSOLE));
    }

    @Test
    void createsTheRiskScoreJob() {
        assertInstanceOf(RiskScoreConsoleJob.class, factory.create(JobType.RISK_SCORE_CONSOLE));
    }

    @Test
    void createsTheJoinJob() {
        assertInstanceOf(RiskJoinKafkaJob.class, factory.create(JobType.RISK_JOIN_KAFKA));
    }
}
