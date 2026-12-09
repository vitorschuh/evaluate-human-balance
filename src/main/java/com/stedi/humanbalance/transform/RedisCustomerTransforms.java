package com.stedi.humanbalance.transform;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.from_json;
import static org.apache.spark.sql.functions.split;
import static org.apache.spark.sql.functions.unbase64;

import com.stedi.humanbalance.schema.Schemas;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

/**
 * redis-server records -> (email, birthYear). Each method does one step, so each can be tested alone.
 * Input of {@link #toEmailAndBirthYear} is a dataset with a string {@code value} column.
 */
public final class RedisCustomerTransforms {

    private RedisCustomerTransforms() { }

    public static Dataset<Row> toEmailAndBirthYear(Dataset<Row> records) {
        return withBirthYear(
                withEmailAndBirthDay(
                        parseCustomer(
                                decodeCustomer(
                                        extractEncodedCustomer(
                                                parseEnvelope(records))))));
    }

    /** Parses the redis-source JSON envelope and flattens its fields. */
    public static Dataset<Row> parseEnvelope(Dataset<Row> records) {
        return records
                .select(from_json(col("value"), Schemas.redisEnvelope()).alias("envelope"))
                .select("envelope.*");
    }

    /**
     * Takes the first sorted-set element (Base64 text). Redis republishes every write, not only customers,
     * so rows without an element are dropped here.
     */
    public static Dataset<Row> extractEncodedCustomer(Dataset<Row> envelopes) {
        Column element = col("zSetEntries").getItem(0).getField("element");
        return envelopes
                .select(element.alias("encodedCustomer"))
                .where(col("encodedCustomer").isNotNull());
    }

    /** Base64 -> JSON text. */
    public static Dataset<Row> decodeCustomer(Dataset<Row> encoded) {
        return encoded.select(unbase64(col("encodedCustomer")).cast("string").alias("customer"));
    }

    /** JSON text -> customerName, email, phone, birthDay. Invalid JSON yields null columns. */
    public static Dataset<Row> parseCustomer(Dataset<Row> decoded) {
        return decoded
                .select(from_json(col("customer"), Schemas.customer()).alias("customer"))
                .select("customer.*");
    }

    /** Keeps only customers that have both an email and a birth date. */
    public static Dataset<Row> withEmailAndBirthDay(Dataset<Row> customers) {
        return customers
                .select("email", "birthDay")
                .where(col("email").isNotNull().and(col("birthDay").isNotNull()));
    }

    /** Replaces birthDay (yyyy-MM-dd) with birthYear. */
    public static Dataset<Row> withBirthYear(Dataset<Row> emailAndBirthDay) {
        return emailAndBirthDay.select(col("email"), birthYear(col("birthDay")).alias("birthYear"));
    }

    /** First segment of a "yyyy-MM-dd" date. */
    static Column birthYear(Column birthDay) {
        return split(birthDay, "-").getItem(0);
    }
}
