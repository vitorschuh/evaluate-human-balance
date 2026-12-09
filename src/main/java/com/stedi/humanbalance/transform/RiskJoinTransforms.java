package com.stedi.humanbalance.transform;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.struct;
import static org.apache.spark.sql.functions.to_json;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

/** Joins risk scores with birth years and shapes the result for the customer-risk topic. */
public final class RiskJoinTransforms {

    private RiskJoinTransforms() { }

    /** (customer, score) + (email, birthYear) -> (customer, score, email, birthYear), matched by email. */
    public static Dataset<Row> joinByEmail(Dataset<Row> riskScores, Dataset<Row> birthYears) {
        return riskScores
                .join(birthYears, riskScores.col("customer").equalTo(birthYears.col("email")))
                .select(
                        riskScores.col("customer"),
                        riskScores.col("score"),
                        birthYears.col("email"),
                        birthYears.col("birthYear"));
    }

    /**
     * One JSON string per row in a {@code value} column, the shape the Kafka sink requires.
     * The score is a string, e.g. {"customer":"a@b.com","score":"28.5","email":"a@b.com","birthYear":"1963"}.
     */
    public static Dataset<Row> toKafkaPayload(Dataset<Row> joined) {
        return joined.select(to_json(struct(
                col("customer"),
                col("score").cast("string").alias("score"),
                col("email"),
                col("birthYear"))).alias("value"));
    }
}
