package com.stedi.humanbalance.transform;

import static com.stedi.humanbalance.transform.SparkTestSupport.spark;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Arrays;
import java.util.List;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.junit.jupiter.api.Test;

class RiskJoinTransformsTest {

    private static Dataset<Row> riskScores() {
        return spark().sql("SELECT * FROM VALUES ('a@test.com', 28.5D), ('b@test.com', -3.0D), ('c@test.com', 1.0D)"
                + " AS t(customer, score)");
    }

    private static Dataset<Row> birthYears() {
        return spark().sql("SELECT * FROM VALUES ('a@test.com', '1963'), ('b@test.com', '1950'), ('z@test.com', '1940')"
                + " AS t(email, birthYear)");
    }

    @Test
    void joinByEmailKeepsOnlyCustomersPresentOnBothSides() {
        List<Row> rows = RiskJoinTransforms.joinByEmail(riskScores(), birthYears())
                .orderBy("customer")
                .collectAsList();

        assertEquals(2, rows.size());
        assertEquals("a@test.com", rows.get(0).getAs("customer"));
        assertEquals("1963", rows.get(0).getAs("birthYear"));
        assertEquals("b@test.com", rows.get(1).getAs("email"));
    }

    @Test
    void joinByEmailReturnsTheFourExpectedColumns() {
        String[] columns = RiskJoinTransforms.joinByEmail(riskScores(), birthYears()).columns();

        assertEquals(Arrays.asList("customer", "score", "email", "birthYear"), Arrays.asList(columns));
    }

    @Test
    void toKafkaPayloadBuildsTheJsonWithScoreAsString() {
        Dataset<Row> joined = RiskJoinTransforms.joinByEmail(riskScores(), birthYears()).where("customer = 'a@test.com'");

        Row row = RiskJoinTransforms.toKafkaPayload(joined).first();

        assertEquals("value", row.schema().fieldNames()[0]);
        assertEquals("{\"customer\":\"a@test.com\",\"score\":\"28.5\",\"email\":\"a@test.com\",\"birthYear\":\"1963\"}",
                row.getString(0));
    }
}
