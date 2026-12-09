package com.stedi.humanbalance.job;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class JobTypeTest {

    @Test
    void everyJobCanBeFoundByItsCliName() {
        for (JobType type : JobType.values()) {
            assertEquals(type, JobType.fromCliName(type.cliName()));
        }
    }

    @Test
    void unknownNameListsTheValidOnes() {
        IllegalArgumentException error =
                assertThrows(IllegalArgumentException.class, () -> JobType.fromCliName("nope"));

        assertTrue(error.getMessage().contains("risk-join-kafka"));
    }
}
