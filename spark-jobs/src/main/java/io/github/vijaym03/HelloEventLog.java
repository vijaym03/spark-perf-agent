package io.github.vijaym03.sparkjobs;

import org.apache.spark.sql.SparkSession;

public class HelloEventLog {
    public static void main(String[] args) {
        SparkSession spark = SparkSession.builder()
                .appName("hello-event-log")
                .master("local[2]")
                .config("spark.eventLog.enabled", "true")
                .config("spark.eventLog.dir", "file:///tmp/spark-events")
                .config("spark.eventLog.rolling.enabled", "true")
                .config("spark.eventLog.compress", "true")
                .getOrCreate();

        long evens = spark.range(1_000_000).filter("id % 2 = 0").count();
        System.out.println("even numbers: " + evens);

        spark.stop();
    }
}