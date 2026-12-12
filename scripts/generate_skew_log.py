from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("skew-demo")
    .config("spark.eventLog.enabled", "true")
    .config("spark.eventLog.dir", "file:///Users/vijaym/project/spark-perf-agent/spark-events")
    .config("spark.sql.adaptive.enabled", "false")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

# 2M rows; 80% of them share the same key (1) -> heavy skew
df = spark.range(0, 2_000_000).withColumn(
    "key",
    F.when(F.col("id") % 10 < 8, F.lit(1)).otherwise(F.col("id") % 1000),
)

# groupBy forces a shuffle: all rows with key=1 land in ONE task
result = df.groupBy("key").agg(F.count("*").alias("cnt"), F.sum("id").alias("total"))
print("groups:", result.count())

spark.stop()