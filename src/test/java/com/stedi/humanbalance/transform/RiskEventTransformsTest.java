package com.stedi.humanbalance.transform;

import static com.stedi.humanbalance.transform.SparkTestSupport.records;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import org.apache.spark.sql.Row;
import org.junit.jupiter.api.Test;

class RiskEventTransformsTest {

    private static final String EVENT =
            "{\"customer\":\"gail@test.com\",\"score\":-24.0,\"riskDate\":\"2026-12-08T23:39:52.836Z\"}";

    @Test
    void parseRiskEventsReadsAllFields() {
        Row row = RiskEventTransforms.parseRiskEvents(records(EVENT)).first();

        assertEquals("gail@test.com", row.getAs("customer"));
        assertEquals(-24.0, row.<Double>getAs("score"));
        assertEquals("2026-12-08T23:39:52.836Z", row.getAs("riskDate"));
    }

    @Test
    void toCustomerAndScoreKeepsTwoColumns() {
        Row row = RiskEventTransforms.toCustomerAndScore(records(EVENT)).first();

        assertEquals(2, row.length());
        assertEquals("customer", row.schema().fieldNames()[0]);
        assertEquals("score", row.schema().fieldNames()[1]);
    }

    @Test
    void selectCustomerAndScoreDropsMalformedEvents() {
        String noScore = "{\"customer\":\"x@test.com\",\"riskDate\":\"2026-12-08\"}";

        List<Row> rows = RiskEventTransforms
                .toCustomerAndScore(records(EVENT, noScore, "garbage"))
                .collectAsList();

        assertEquals(1, rows.size());
    }
}
