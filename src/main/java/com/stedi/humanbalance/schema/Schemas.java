package com.stedi.humanbalance.schema;

import org.apache.spark.sql.types.ArrayType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

/**
 * JSON schemas of the messages we consume. Field names are case-sensitive: a wrong name silently becomes null.
 * The Redis source emits both {@code zSetEntries} and {@code zsetEntries}; only one is declared on purpose.
 */
public final class Schemas {

    private Schemas() { }

    /** Envelope published by redis-source on the redis-server topic. */
    public static StructType redisEnvelope() {
        StructType entry = new StructType()
                .add("element", DataTypes.StringType)
                .add("score", DataTypes.DoubleType);
        return new StructType()
                .add("key", DataTypes.StringType)
                .add("existType", DataTypes.StringType)
                .add("ch", DataTypes.BooleanType)
                .add("incr", DataTypes.BooleanType)
                .add("zSetEntries", new ArrayType(entry, true));
    }

    /** Customer record, Base64-encoded inside {@code zSetEntries[0].element}. */
    public static StructType customer() {
        return new StructType()
                .add("customerName", DataTypes.StringType)
                .add("email", DataTypes.StringType)
                .add("phone", DataTypes.StringType)
                .add("birthDay", DataTypes.StringType);
    }

    /** Risk event published by STEDI on the stedi-events topic. */
    public static StructType riskEvent() {
        return new StructType()
                .add("customer", DataTypes.StringType)
                .add("score", DataTypes.DoubleType)
                .add("riskDate", DataTypes.StringType);
    }
}
