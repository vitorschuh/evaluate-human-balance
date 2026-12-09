package com.stedi.humanbalance.config;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.Map;
import org.junit.jupiter.api.Test;

class AppConfigTest {

    @Test
    void defaultsMatchTheDockerComposeSetup() {
        AppConfig config = AppConfig.defaults();

        assertEquals("kafka:19092", config.bootstrapServers());
        assertEquals("redis-server", config.redisTopic());
        assertEquals("stedi-events", config.eventsTopic());
        assertEquals("customer-risk", config.riskTopic());
        assertEquals("earliest", config.startingOffsets());
    }

    @Test
    void environmentOverridesDefaults() {
        AppConfig config = AppConfig.fromEnv(Map.of(
                "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092",
                "RISK_TOPIC", "risk-out"));

        assertEquals("localhost:9092", config.bootstrapServers());
        assertEquals("risk-out", config.riskTopic());
        assertEquals("redis-server", config.redisTopic());
    }

    @Test
    void blankValuesAreRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> AppConfig.fromEnv(Map.of("REDIS_TOPIC", "  ")));
    }
}
