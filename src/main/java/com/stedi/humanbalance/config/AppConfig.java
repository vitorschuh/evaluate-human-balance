package com.stedi.humanbalance.config;

import java.util.Map;

/** Immutable runtime settings. Defaults match docker-compose; every value can be overridden by env var. */
public final class AppConfig {

    static final String DEFAULT_BOOTSTRAP_SERVERS = "kafka:19092";
    static final String DEFAULT_REDIS_TOPIC = "redis-server";
    static final String DEFAULT_EVENTS_TOPIC = "stedi-events";
    static final String DEFAULT_RISK_TOPIC = "customer-risk";
    static final String DEFAULT_CHECKPOINT_DIR = "/home/workspace/spark/checkpoints/kafkajoin";
    static final String DEFAULT_STARTING_OFFSETS = "earliest";

    private final String bootstrapServers;
    private final String redisTopic;
    private final String eventsTopic;
    private final String riskTopic;
    private final String checkpointDir;
    private final String startingOffsets;

    public AppConfig(String bootstrapServers, String redisTopic, String eventsTopic,
                     String riskTopic, String checkpointDir, String startingOffsets) {
        this.bootstrapServers = requireText("bootstrapServers", bootstrapServers);
        this.redisTopic = requireText("redisTopic", redisTopic);
        this.eventsTopic = requireText("eventsTopic", eventsTopic);
        this.riskTopic = requireText("riskTopic", riskTopic);
        this.checkpointDir = requireText("checkpointDir", checkpointDir);
        this.startingOffsets = requireText("startingOffsets", startingOffsets);
    }

    public static AppConfig defaults() {
        return fromEnv(Map.of());
    }

    public static AppConfig fromEnv(Map<String, String> env) {
        return new AppConfig(
                env.getOrDefault("KAFKA_BOOTSTRAP_SERVERS", DEFAULT_BOOTSTRAP_SERVERS),
                env.getOrDefault("REDIS_TOPIC", DEFAULT_REDIS_TOPIC),
                env.getOrDefault("EVENTS_TOPIC", DEFAULT_EVENTS_TOPIC),
                env.getOrDefault("RISK_TOPIC", DEFAULT_RISK_TOPIC),
                env.getOrDefault("CHECKPOINT_DIR", DEFAULT_CHECKPOINT_DIR),
                env.getOrDefault("STARTING_OFFSETS", DEFAULT_STARTING_OFFSETS));
    }

    public String bootstrapServers() { return bootstrapServers; }
    public String redisTopic() { return redisTopic; }
    public String eventsTopic() { return eventsTopic; }
    public String riskTopic() { return riskTopic; }
    public String checkpointDir() { return checkpointDir; }
    public String startingOffsets() { return startingOffsets; }

    private static String requireText(String name, String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        return value;
    }
}
