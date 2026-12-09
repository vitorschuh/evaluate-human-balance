package com.stedi.humanbalance.transform;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Base64;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

/** One local SparkSession shared by all transform tests, plus helpers to build input rows. */
final class SparkTestSupport {

    private static SparkSession session;

    private SparkTestSupport() { }

    static synchronized SparkSession spark() {
        if (session == null) {
            session = SparkSession.builder()
                    .master("local[2]")
                    .appName("human-balance-tests")
                    .config("spark.ui.enabled", "false")
                    .config("spark.sql.shuffle.partitions", "2")
                    .getOrCreate();
            session.sparkContext().setLogLevel("ERROR");
        }
        return session;
    }

    /** Dataset with a single string column named "value", like the Kafka source produces. */
    static Dataset<Row> records(String... values) {
        return spark().createDataset(Arrays.asList(values), Encoders.STRING()).toDF("value");
    }

    static String base64(String text) {
        return Base64.getEncoder().encodeToString(text.getBytes(StandardCharsets.UTF_8));
    }

    /** A redis-source envelope carrying one sorted-set element. */
    static String envelope(String element) {
        return "{\"key\":\"k\",\"existType\":\"NONE\",\"ch\":false,\"incr\":false,"
                + "\"zSetEntries\":[{\"element\":\"" + element + "\",\"score\":0.0}]}";
    }

    static String customerJson(String email, String birthDay) {
        return "{\"customerName\":\"Test User\",\"email\":\"" + email + "\","
                + "\"phone\":\"8015551212\",\"birthDay\":\"" + birthDay + "\"}";
    }
}
