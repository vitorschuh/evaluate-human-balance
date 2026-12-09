package com.stedi.humanbalance.job;

import java.util.Arrays;
import java.util.stream.Collectors;

/** The jobs that can be launched, with the name used on the command line. */
public enum JobType {
    REDIS_BIRTH_YEAR_CONSOLE("redis-birth-year-console"),
    RISK_SCORE_CONSOLE("risk-score-console"),
    RISK_JOIN_KAFKA("risk-join-kafka");

    private final String cliName;

    JobType(String cliName) {
        this.cliName = cliName;
    }

    public String cliName() {
        return cliName;
    }

    public static JobType fromCliName(String name) {
        return Arrays.stream(values())
                .filter(type -> type.cliName.equals(name))
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException(
                        "Unknown job '" + name + "'. Valid jobs: " + validNames()));
    }

    public static String validNames() {
        return Arrays.stream(values()).map(JobType::cliName).collect(Collectors.joining(", "));
    }
}
