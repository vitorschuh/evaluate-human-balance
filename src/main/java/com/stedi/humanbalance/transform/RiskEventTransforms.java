package com.stedi.humanbalance.transform;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.from_json;

import com.stedi.humanbalance.schema.Schemas;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

/** stedi-events records -> (customer, score). Input has a string {@code value} column. */
public final class RiskEventTransforms {

    private RiskEventTransforms() { }

    public static Dataset<Row> toCustomerAndScore(Dataset<Row> records) {
        return selectCustomerAndScore(parseRiskEvents(records));
    }

    /** Parses the risk event JSON into customer, score, riskDate. */
    public static Dataset<Row> parseRiskEvents(Dataset<Row> records) {
        return records
                .select(from_json(col("value"), Schemas.riskEvent()).alias("event"))
                .select("event.*");
    }

    /** Drops malformed events and keeps only what the join needs. */
    public static Dataset<Row> selectCustomerAndScore(Dataset<Row> events) {
        return events
                .select("customer", "score")
                .where(col("customer").isNotNull().and(col("score").isNotNull()));
    }
}
