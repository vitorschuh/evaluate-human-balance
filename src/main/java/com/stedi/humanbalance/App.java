package com.stedi.humanbalance;

import com.stedi.humanbalance.config.AppConfig;
import com.stedi.humanbalance.job.JobType;
import com.stedi.humanbalance.job.StreamJobFactory;
import com.stedi.humanbalance.spark.SparkSessionFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.StreamingQueryException;

/** Entry point: {@code App <job-name>}. Runs until the query is stopped, so the application stays alive. */
public final class App {

    private App() { }

    public static void main(String[] args) throws StreamingQueryException {
        if (args.length != 1) {
            System.err.println("Usage: App <job>. Jobs: " + JobType.validNames());
            System.exit(2);
        }
        JobType type = JobType.fromCliName(args[0]);

        SparkSession spark = SparkSessionFactory.create("stedi-" + type.cliName());
        new StreamJobFactory(spark, AppConfig.fromEnv(System.getenv()))
                .create(type)
                .start()
                .awaitTermination();
    }
}
