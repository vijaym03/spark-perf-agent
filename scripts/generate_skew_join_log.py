from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("skew-join-demo")
    .config("spark.eventLog.enabled", "true")
    .config("spark.eventLog.dir", "file:///Users/vijaym/project/spark-perf-agent/spark-events")
    .config("spark.sql.adaptive.enabled", "false")           # AQE would split the skewed partition
    .config("spark.sql.autoBroadcastJoinThreshold", "-1")    # no broadcast join, force a shuffle join
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

# Big table: 6M rows, 80% of them share key 1
facts = spark.range(0, 6_000_000).withColumn(
    "key", F.when(F.col("id") % 10 < 8, F.lit(1)).otherwise(F.col("id") % 1000)
)

# Small lookup table: 1000 keys
dim = (
    spark.range(0, 1000)
    .withColumnRenamed("id", "key")
    .withColumn("label", F.concat(F.lit("k"), F.col("key").cast("string")))
)

joined = facts.join(dim, "key")
joined.agg(F.count("*").alias("rows"), F.sum("id").alias("total")).show()

spark.stop()
