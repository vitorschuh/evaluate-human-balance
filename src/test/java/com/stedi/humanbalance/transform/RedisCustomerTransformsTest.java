package com.stedi.humanbalance.transform;

import static com.stedi.humanbalance.transform.SparkTestSupport.base64;
import static com.stedi.humanbalance.transform.SparkTestSupport.customerJson;
import static com.stedi.humanbalance.transform.SparkTestSupport.envelope;
import static com.stedi.humanbalance.transform.SparkTestSupport.records;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.List;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.junit.jupiter.api.Test;

class RedisCustomerTransformsTest {

    private static final String CUSTOMER_ENVELOPE =
            envelope(base64(customerJson("gail@test.com", "1963-05-10")));

    @Test
    void parseEnvelopeReadsLowercaseFields() {
        Row row = RedisCustomerTransforms.parseEnvelope(records(CUSTOMER_ENVELOPE)).first();

        assertEquals("k", row.getAs("key"));
        assertEquals(false, row.getAs("ch"));
        assertEquals(false, row.getAs("incr"));
    }

    @Test
    void extractEncodedCustomerDropsWritesWithoutElement() {
        String noEntries = "{\"key\":\"other\",\"existType\":\"NONE\",\"ch\":false,\"incr\":false}";

        List<Row> rows = RedisCustomerTransforms
                .extractEncodedCustomer(RedisCustomerTransforms.parseEnvelope(records(CUSTOMER_ENVELOPE, noEntries)))
                .collectAsList();

        assertEquals(1, rows.size());
        assertEquals(base64(customerJson("gail@test.com", "1963-05-10")), rows.get(0).getString(0));
    }

    @Test
    void decodeCustomerTurnsBase64IntoJsonText() {
        String json = customerJson("a@test.com", "1970-01-01");
        Dataset<Row> encoded = records(base64(json)).toDF("encodedCustomer");

        assertEquals(json, RedisCustomerTransforms.decodeCustomer(encoded).first().getString(0));
    }

    @Test
    void parseCustomerGivesNullColumnsForInvalidJson() {
        Dataset<Row> decoded = records("not json").toDF("customer");

        Row row = RedisCustomerTransforms.parseCustomer(decoded).first();

        assertNull(row.getAs("email"));
        assertNull(row.getAs("birthDay"));
    }

    @Test
    void withEmailAndBirthDayKeepsOnlyCompleteCustomers() {
        Dataset<Row> customers = RedisCustomerTransforms.parseCustomer(records(
                customerJson("ok@test.com", "1960-01-01"),
                "{\"customerName\":\"No email\",\"birthDay\":\"1960-01-01\"}",
                "{\"customerName\":\"No birth\",\"email\":\"x@test.com\"}").toDF("customer"));

        List<Row> rows = RedisCustomerTransforms.withEmailAndBirthDay(customers).collectAsList();

        assertEquals(1, rows.size());
        assertEquals("ok@test.com", rows.get(0).getAs("email"));
    }

    @Test
    void withBirthYearKeepsTheFirstSegmentOfTheDate() {
        Dataset<Row> input = records("1963-05-10").toDF("birthDay")
                .selectExpr("'gail@test.com' AS email", "birthDay");

        Row row = RedisCustomerTransforms.withBirthYear(input).first();

        assertEquals("gail@test.com", row.getAs("email"));
        assertEquals("1963", row.getAs("birthYear"));
    }

    @Test
    void toEmailAndBirthYearRunsTheWholePipelineAndSkipsNonCustomerWrites() {
        String notACustomer = envelope(base64("{\"testTime\":1,\"duration\":3}"));
        String garbage = "garbage";

        List<Row> rows = RedisCustomerTransforms
                .toEmailAndBirthYear(records(CUSTOMER_ENVELOPE, notACustomer, garbage))
                .collectAsList();

        assertEquals(1, rows.size());
        assertEquals("gail@test.com", rows.get(0).getAs("email"));
        assertEquals("1963", rows.get(0).getAs("birthYear"));
    }
}
