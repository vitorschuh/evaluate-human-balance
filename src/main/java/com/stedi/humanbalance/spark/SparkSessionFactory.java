package com.stedi.humanbalance.spark;

import org.apache.spark.sql.SparkSession;

/** Builds the SparkSession. The master comes from spark-submit, so it is not set here. */
public final class SparkSessionFactory {

    private SparkSessionFactory() { }

    public static SparkSession create(String appName) {
        SparkSession session = SparkSession.builder().appName(appName).getOrCreate();
        session.sparkContext().setLogLevel("WARN");
        return session;
    }
}
